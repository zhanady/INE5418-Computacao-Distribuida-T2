import asyncio
from dataclasses import dataclass
import json
import random
import time
import tkinter as tk
from tkinter import ttk

from statemachine.applier import Applier
from statemachine.kv import KVStateMachine

'''
RESTRIÇÕES:

    - A configuração do cluster é fixa (Rust pleno prevê mudança de configuração), com simulação limitada de falhas.

	- Sem heartbeats: Cada AppendEntries APC será necessariamente devido a uma requisição de um cliente, com exceção 
	do instante que o líder se elege.
	
	- Sem cliente real: O servidor simulará requisições do cliente.

	- Topologia ponto a ponto: Todos os servidores estarão conectados com todos os servidores.

	- Limites sobre reenvio: Candidatos não reenviam RPCs. Se o líder receber a recusa de um AppendEntries, ele irá subtrair
	o nextIndex de modo a encontrar o entry em comum ao seguidor comunicado, mas a requisição não será reenviada na hora.

'''

FOLLOWER = "FOLLOWER"
CANDIDATE = "CANDIDATE"
LEADER = "LEADER"


# Classe para parametrizar os intervalos de tempos
# para geração aleatória de timeouts
@dataclass
class RaftConfig:
    # Determina o período de timeout de eleições
    election_timeout_min: float = 3.0
    election_timeout_max: float = 6.0
    # Determina de quanto em quanto tempo ocorre a verificação do
    # timeout das eleições
    election_tick_interval: float = 0.2
    # Determina o período que o "cliente" manda requisições
    # Precisa ser menor que election_timeout_min: sem heartbeats periódicos,
    # o timer dos seguidores só é reiniciado pelas requisições do cliente.
    client_req_min: float = 0.5
    client_req_max: float = 1.5
    # Determina o timeout para um commit ser realizado
    # applier_wait_timeout: float = 3.0


# Lançada por propose() quando o nó não é o líder
class NotLeader(Exception):
    pass


# Classe que explicita um log entry
class LogEntry:
    def __init__(self, term, command):
        self.term = term
        self.command = command

    def to_dict(self):
        return {"term": self.term, "command": self.command}


# Classe que descreve uma instância de um cluster Raft. Os comportamentos
# para os três estados de um servidor estão contidos na classe.
class RaftNode:
    def __init__(self, node_id, peers, config: RaftConfig = None):
        # Definições de rede (endereço e porta) e dos servidores
        self.node_id = node_id
        self.peers = peers
        self.host, self.port = peers[node_id]
        self.config = config or RaftConfig()

        # Estado persistente
        self.current_term = 0
        self.voted_for = None
        self.log = [LogEntry(0, None)]

        # Estado volátil (lastApplied está contido na instância de Applier,
        # declarada a frente)
        self.state = FOLLOWER
        self.commit_index = 0

        # Estado volátil (só pro Leader)
        self.next_index = {}
        self.match_index = {}

        # Máquina de Estados e Applier
        self.state_machine = KVStateMachine()
        self.applier = Applier(get_entry=self._get_entry, state_machine=self.state_machine)

        self.client_seq = 0  # Sequência de mensagens do "cliente"
        self.election_timeout = self._random_election_timeout()  # Timeout eleições
        self.last_heartbeat = time.time()  # Registro do heartbeat

        self.transport = None  # Representa uma "conexão" UDP (cria um socket por debaixo dos panos)
        self.is_paused = False  # Interrupção temporária
        self.is_dead = False  # Morte permanente

    ''' REDE E UTILITÁRIOS '''

    # Pega um valor aleatório entre o intervalo especificado
    def _random_election_timeout(self) -> float:
        return random.uniform(
            self.config.election_timeout_min,
            self.config.election_timeout_max
        )

    # Resgata um entry do log
    def _get_entry(self, index):
        e = self.log[index]
        return {"index": index, "term": e.term, "command": e.command}

    # Inicia a execução do servidor
    async def start(self):
        loop = asyncio.get_running_loop()
        # Criação da abstração do socket
        try:
            self.transport, _ = await loop.create_datagram_endpoint(
                lambda: RaftProtocol(self),
                local_addr=(self.host, self.port)
            )
            print(f"[{self.node_id}] Rodando em {self.host}:{self.port} como {self.state}")
        except Exception as e:
            print(f"[{self.node_id}] Erro ao iniciar socket: {e}")
            self.is_dead = True

        # Executa de modo concorrente e assíncrona as rotinas para Follower, Candidate e Leader.
        # As rotinas são executadas, mas a ação ira ocorrer apenas para o estado em que está o servidor.
        asyncio.create_task(self.election_timer_loop())
        asyncio.create_task(self.client_simulation_loop())

    # Interrompe ou retoma o nodo
    def toggle_pause(self):
        if self.is_dead:
            print(f"[{self.node_id}] Já está morto e não pode ser interrompido/reativado.")
            return
        self.is_paused = not self.is_paused
        if self.is_paused:
            print(f"[{self.node_id}] -> NÓ INTERROMPIDO (pausado).")
        else:
            self.reset_election_timeout()
            print(f"[{self.node_id}] -> NÓ REATIVADO.")

    # Encerra permanentemente o nó (fecha o socket).
    def kill(self):
        if self.is_dead:
            print(f"[{self.node_id}] Já está morto.")
            return
        self.is_dead = True
        self.is_paused = True
        if self.transport:
            self.transport.close()
        print(f"[{self.node_id}] -> NÓ MORTO PERMANENTEMENTE.")

    @property
    def is_active(self):
        return not self.is_dead and not self.is_paused

    # Reinicia o contador para realizar a eleição
    def reset_election_timeout(self):
        self.election_timeout = self._random_election_timeout()
        self.last_heartbeat = time.time()

    # Envia uma mensagem ou requisição para o nodo registrado no ID posto
    # como argumento
    def send_message(self, dest_id, message):
        if not self.is_active or dest_id not in self.peers:
            return
        dest_addr = self.peers[dest_id]
        data = json.dumps(message).encode('utf-8')
        try:
            self.transport.sendto(data, dest_addr)
        except Exception:
            pass

    ''' ALGORITMO DE CONSENSO (Raft) '''

    # Recebe datagramas e trata eles conforme o formato
    # da mensagem
    def handle_packet(self, data, _addr):
        if not self.is_active:
            return
        try:
            msg = json.loads(data.decode('utf-8'))
            mtype = msg["type"]
            mterm = msg["term"]

            if mterm > self.current_term:
                self.current_term = mterm
                self.state = FOLLOWER
                self.voted_for = None

            if mtype == "REQUEST_VOTE":
                self.handle_request_vote(msg)
            elif mtype == "REQUEST_VOTE_RESP":
                self.handle_request_vote_resp(msg)
            elif mtype == "APPEND_ENTRIES":
                self.handle_append_entries(msg)
            elif mtype == "APPEND_ENTRIES_RESP":
                self.handle_append_entries_resp(msg)
        except Exception as e:
            print(f"[{self.node_id}] Erro ao processar pacote: {e}")

    # Realiza a verificação do timeout da eleição: se o timeout estoura,
    # o nodo irá tentar forçar eleição.
    async def election_timer_loop(self):
        while not self.is_dead:
            await asyncio.sleep(self.config.election_tick_interval)
            if not self.is_active:
                continue
            if self.state != LEADER:
                if time.time() - self.last_heartbeat > self.election_timeout:
                    print(f"[{self.node_id}] Timeout de eleição atingido. Virando CANDIDATO.")
                    await self.start_election()

    # Realiza uma eleição enviando em broadcast um RequestVote RPC
    async def start_election(self):
        if not self.is_active:
            return
        self.state = CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.reset_election_timeout()

        last_log_index = len(self.log) - 1
        last_log_term = self.log[last_log_index].term
        self.votes_received = {self.node_id}

        # Constrói e envia o RequestVote RPC em broadcast
        msg = {
            "type": "REQUEST_VOTE",
            "term": self.current_term,
            "candidateId": self.node_id,
            "lastLogIndex": last_log_index,
            "lastLogTerm": last_log_term
        }
        for peer_id in self.peers:
            if peer_id != self.node_id:
                self.send_message(peer_id, msg)

    # Lida com o recebimento de um RequestVote RPC por parte do nodo.
    def handle_request_vote(self, msg):
        if not self.is_active:
            return
        term = msg["term"]
        candidate_id = msg["candidateId"]
        last_log_index = msg["lastLogIndex"]
        last_log_term = msg["lastLogTerm"]

        grant_vote = False
        my_last_index = len(self.log) - 1
        my_last_term = self.log[my_last_index].term

        # Verificação do term e do voto
        term_ok = term > self.current_term or (
                term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id))
        # Validação do log
        log_ok = (last_log_term > my_last_term) or \
                 (last_log_term == my_last_term and last_log_index >= my_last_index)

        if term_ok and log_ok:
            self.voted_for = candidate_id
            grant_vote = True
            self.reset_election_timeout()
            print(f"[{self.node_id}] Voto concedido para {candidate_id} no termo {term}")

        # Constrói e envia a resposta ao RequestVote RPC
        resp = {
            "type": "REQUEST_VOTE_RESP",
            "term": self.current_term,
            "voteGranted": grant_vote,
            "fromId": self.node_id
        }
        self.send_message(candidate_id, resp)

    # Lida com o recebimento da resposta ao RequestVote RPC
    def handle_request_vote_resp(self, msg):
        if not self.is_active:
            return
        if self.state == CANDIDATE and msg["term"] == self.current_term:
            if msg["voteGranted"]:
                self.votes_received.add(msg["fromId"])
                majority = (len(self.peers) // 2) + 1
                # Se parte majoritária do cluster votou em um Candidate, ele se torna Leader
                if len(self.votes_received) >= majority:
                    print(f"[{self.node_id}] Venci a eleição! Tornando-me LÍDER no termo {self.current_term}")
                    self.state = LEADER
                    for peer_id in self.peers:
                        if peer_id != self.node_id:
                            # Como os índices começam em zero, (len(self.log)) - 1 + 1 = len(self.log)
                            self.next_index[peer_id] = len(self.log)
                            self.match_index[peer_id] = 0

                    # Envia o heartbeat inicial imediatamente para estabilizar o cluster
                    self.broadcast_append_entries(True)

    # Simula a existência de um cliente enviando requisições ao Leader
    async def client_simulation_loop(self):
        chaves_disponiveis = ["x", "y", "z"]
        operacoes_disponiveis = ["set", "incr", "delete"]

        while not self.is_dead:
            wait_time = random.uniform(self.config.client_req_min, self.config.client_req_max)
            await asyncio.sleep(wait_time)
            if self.is_active and self.state == LEADER:
                self.client_seq += 1
                chave = random.choice(chaves_disponiveis)
                op = random.choice(operacoes_disponiveis)

                cmd = {
                    "op": op,
                    "key": chave,
                    "client_id": self.node_id,
                    "seq": self.client_seq
                }

                # Adiciona o campo "value" dependendo da operação sorteada
                if op == "set":
                    cmd["value"] = random.randint(1, 100)
                elif op == "incr":
                    cmd["value"] = random.randint(1, 10)
                # Se for "delete", não precisa de "value"

                print(f"[{self.node_id}] (Cliente Simulado) Criando comando: {cmd}")
                self.propose(cmd)

    # Coloca o comando no log do líder e replica. Não espera o commit;
    # use applier.wait/wait_async(index, term) para obter o resultado.
    def propose(self, command):
        if not self.is_active or self.state != LEADER:
            raise NotLeader(self.node_id)
        self.log.append(LogEntry(self.current_term, command))
        index = len(self.log) - 1
        self.broadcast_append_entries()
        return index, self.current_term

    # Envia em broadcast os AppendEntries RPC por parte do Leader
    def broadcast_append_entries(self, heartbeat=False):

        for peer_id in self.peers:
            if peer_id != self.node_id:
                prev_log_index = self.next_index.get(peer_id, len(self.log)) - 1
                prev_log_term = self.log[prev_log_index].term if prev_log_index < len(self.log) else 0
                if heartbeat:
                    entries = []
                else:
                    entries = [e.to_dict() for e in self.log[prev_log_index + 1:]]

                # Construção e envio do AppendEntries RPC
                msg = {
                    "type": "APPEND_ENTRIES",
                    "term": self.current_term,
                    "leaderId": self.node_id,
                    "prevLogIndex": prev_log_index,
                    "prevLogTerm": prev_log_term,
                    "entries": entries,
                    "leaderCommit": self.commit_index
                }
                self.send_message(peer_id, msg)

    # Lida com os AppendEntries recebidos
    def handle_append_entries(self, msg):
        if not self.is_active:
            return
        term = msg["term"]
        leader_id = msg["leaderId"]
        prev_log_index = msg["prevLogIndex"]
        prev_log_term = msg["prevLogTerm"]
        entries = msg["entries"]
        leader_commit = msg["leaderCommit"]

        success = False
        last_new_index = 0
        # O AppendEntries só é aceito se o term recebido for no mínimo igual
        # ao do servidor que recebeu.
        if term >= self.current_term:
            self.state = FOLLOWER
            self.reset_election_timeout()
            self.current_term = term

            # Heartbeat (entries vazio) também passa pela verificação de consistência
            if len(self.log) > prev_log_index and self.log[prev_log_index].term == prev_log_term:
                success = True
                insert_index = prev_log_index + 1
                for entry_data in entries:
                    new_entry = LogEntry(entry_data["term"], entry_data["command"])
                    # Realiza a substituição do log do Follower pelo log do Leader se necessário
                    if insert_index < len(self.log):
                        if self.log[insert_index].term != new_entry.term:
                            self.log = self.log[:insert_index]
                            self.log.append(new_entry)
                    else:
                        self.log.append(new_entry)
                    insert_index += 1

                # Último índice que o líder confirmou com esta mensagem. Entradas
                # além dele (cauda antiga) não podem ser contadas nem commitadas.
                last_new_index = prev_log_index + len(entries)
                if leader_commit > self.commit_index:
                    self.commit_index = min(leader_commit, last_new_index)
                    self.applier.advance(self.commit_index)

        resp = {
            "type": "APPEND_ENTRIES_RESP",
            "term": self.current_term,
            "success": success,
            "matchIndex": last_new_index if success else 0,
            "fromId": self.node_id
        }
        self.send_message(leader_id, resp)

    # Lida com as respostas dos Followers aos AppendEntries
    def handle_append_entries_resp(self, msg):
        if not self.is_active:
            return
        if self.state == LEADER and msg["term"] == self.current_term:
            peer_id = msg["fromId"]
            if msg["success"]:
                # respostas podem chegar fora de ordem (UDP); ignora as atrasadas com matchIndex menor
                if msg["matchIndex"] > self.match_index.get(peer_id, 0):
                    self.match_index[peer_id] = msg["matchIndex"]
                    self.next_index[peer_id] = msg["matchIndex"] + 1
                    self.try_commit_entries()
            else:
                # recusa atrasada não pode levar next_index abaixo do que já foi confirmado
                if self.next_index.get(peer_id, 1) > self.match_index.get(peer_id, 0) + 1:
                    self.next_index[peer_id] -= 1

    # Verifica se parte majoritária dos nodos confirmou o entry. Se sim,
    # o entry será "committado"
    def try_commit_entries(self):
        majority = (len(self.peers) // 2) + 1
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n].term == self.current_term:
                matches = 1
                for peer_id in self.peers:
                    if peer_id != self.node_id and self.match_index.get(peer_id, 0) >= n:
                        matches += 1
                if matches >= majority:
                    self.commit_index = n
                    self.applier.advance(self.commit_index)
                    print(f"[{self.node_id}] Commit realizado no entry de índice {self.commit_index}!")
                    break


# Classe que implementa DatagramProtocol, que permite
# especializar a ação de resgate de conteúdo UDP
class RaftProtocol(asyncio.DatagramProtocol):
    def __init__(self, node):
        self.node = node

    def datagram_received(self, data, addr):
        self.node.handle_packet(data, addr)


''' INTEGRAÇÃO COM INTERFACE GRÁFICA '''


# Roda o cluster Raft e a janela que permite operar o cluster
async def run_cluster_and_ui(nodes_dict):
    # Inicializa os servidores
    for node in nodes_dict.values():
        await node.start()

    # Inicializa a GUI
    root = tk.Tk()
    root.title("Controle Cluster")
    root.geometry("420x130")
    root.resizable(False, False)

    node_ids = list(nodes_dict.keys())
    selected_node_var = tk.StringVar(value=node_ids[0])

    # Combobox para selecionar o nó alvo
    combo = ttk.Combobox(
        root,
        textvariable=selected_node_var,
        values=node_ids,
        state="readonly",
        width=18
    )
    combo.pack(pady=(15, 10))

    def acao_interromper():
        target_id = selected_node_var.get()
        nodes_dict[target_id].toggle_pause()

    def acao_matar():
        target_id = selected_node_var.get()
        nodes_dict[target_id].kill()

    def acao_encerrar():
        print("\n" + "=" * 55)
        print("PROGRAMA ENCERRADO. ESTADO FINAL DOS NÓS:")
        print("=" * 55)
        for nid, node in nodes_dict.items():
            status = "MORTO" if node.is_dead else ("INTERROMPIDO" if node.is_paused else "ATIVO")
            print(f"\n--- {nid} [{status} | Papel: {node.state}] ---")
            print(f"Termo Atual: {node.current_term} | Commit Index: {node.commit_index}")
            print(f"Máquina de Estados (KV): {node.state_machine.snapshot()}")
            print("Logs:")
            for index, entry in enumerate(node.log):
                print(f"  [{index}] Termo: {entry.term} | Cmd: {entry.command}")
        print("=" * 55)

        for node in nodes_dict.values():
            if not node.is_dead:
                node.kill()

        root.destroy()
        loop.stop()

    # Frame com os 3 botões solicitados
    btn_frame = tk.Frame(root)
    btn_frame.pack(pady=5)

    btn_interromper = tk.Button(
        btn_frame, text="Interromper Nó", command=acao_interromper,
        width=15
    )
    btn_interromper.grid(row=0, column=0, padx=5)

    btn_matar = tk.Button(
        btn_frame, text="Matar Nó", command=acao_matar,
        width=13
    )
    btn_matar.grid(row=0, column=1, padx=5)

    btn_encerrar = tk.Button(
        btn_frame, text="Encerrar Programa", command=acao_encerrar,
        width=16
    )
    btn_encerrar.grid(row=0, column=2, padx=5)

    loop = asyncio.get_running_loop()

    # Permite o uso do tkinter em um contexto assíncrono
    def tk_update():
        try:
            root.update()
            loop.call_later(0.05, tk_update)
        except tk.TclError:
            pass

    loop.call_soon(tk_update)

    try:
        while True:
            await asyncio.sleep(0.1)
    except asyncio.CancelledError:
        pass


# Declaração dos nodos e da GUI
if __name__ == "__main__":
    peers_config = {
        "node1": ("127.0.0.1", 5001),
        "node2": ("127.0.0.1", 5002),
        "node3": ("127.0.0.1", 5003),
        "node4": ("127.0.0.1", 5004),
        "node5": ("127.0.0.1", 5005),
    }

    cluster_nodes = {nid: RaftNode(nid, peers_config) for nid in peers_config}

    try:
        asyncio.run(run_cluster_and_ui(cluster_nodes))
    except (KeyboardInterrupt, RuntimeError):
        pass
