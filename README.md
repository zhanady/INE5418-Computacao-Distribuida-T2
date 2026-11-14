# Raft: replicação de máquina de estados

**INE5418 – Computação Distribuída (UFSC) – 2026/2 – Trabalho 2**

**Grupo 9:** Caetano Luiz Pereira, Joshua Cruz do Amaral, Lorena Quintino do Ó, Zainab Hanady Ibrahim Olivella

## Resumo

Implementação do protocolo de consenso **Raft** em Python. Um cluster de 5 nós elege um líder e replica um log de comandos, que é aplicado em um banco chave-valor em todos os nós. Assim, o serviço continua funcionando e consistente mesmo quando um nó (inclusive o líder) falha.

O programa sobe o cluster inteiro e abre uma janela de controle para pausar ou matar nós e acompanhar o que acontece.

## Funcionalidades

- Eleição de líder (termos, votação e timeout aleatório)
- Replicação do log do líder para os seguidores
- Commit de entradas quando gravadas na maioria dos nós
- Banco chave-valor replicado (`set`, `get`, `delete`, `incr`, `cas`)
- Cliente simulado que gera comandos automaticamente
- Janela para simular falhas: pausar, reativar e matar nós

## Tecnologias

Python 3, `asyncio`, sockets UDP, Tkinter (interface) e pytest (testes).

## Pré-requisitos e instalação

- **Python 3** (testado com 3.12)
- **Tkinter**
  - Windows e macOS: já vem com o instalador oficial do Python
  - Linux (Debian/Ubuntu): `sudo apt install python3-tk`

Basta baixar e extrair o projeto. As portas UDP **5001 a 5005** precisam estar livres em `127.0.0.1`.

## Estrutura do código

```
.
├── raft/
│   └── raft.py          # protocolo Raft, simulação do cluster e janela de controle
├── statemachine/
│   ├── kv.py            # máquina de estados (banco chave-valor)
│   └── applier.py       # aplica as entradas commitadas na máquina de estados
└── tests/               # testes da máquina de estados e do applier
```

## Como executar

Na **raiz do projeto** (a pasta que contém `raft/` e `statemachine/`), rode:

```bash
python3 -m raft.raft
```

No Windows, use `python` no lugar de `python3`. Use exatamente esse formato: rodar `python -m raft/raft.py`. 

Um único comando sobe os 5 nós (`node1` a `node5`, portas 5001 a 5005) e abre a janela **Controle Cluster**. Cada nó é uma tarefa dentro do mesmo processo, então não é preciso abrir um terminal por nó.

### Número de nós e portas

Por padrão o cluster tem **5 nós, nas portas 5001 a 5005** (`127.0.0.1`). Para usar mais ou menos nós, ou outras portas, edite o dicionário `peers_config` no final do arquivo `raft/raft.py`, na seção `if __name__ == "__main__"`:

```python
peers_config = {
    "node1": ("127.0.0.1", 5001),
    "node2": ("127.0.0.1", 5002),
    "node3": ("127.0.0.1", 5003),
    "node4": ("127.0.0.1", 5004),
    "node5": ("127.0.0.1", 5005),
}
```

Cada linha é um nó (nome, endereço e porta). Ao adicionar ou remover linhas, a maioria necessária para eleger o líder e commitar é recalculada sozinha, e a janela de controle passa a listar os nós do dicionário.
## Como usar

Os nós começam sozinhos: após alguns segundos um deles é eleito líder e passa a gerar comandos automaticamente. O terminal mostra o que acontece (eleições, votos, comandos e commits).

Na janela, escolha um nó na lista e use os botões:

| Botão | O que faz |
|---|---|
| **Interromper Nó** | Pausa o nó. Clicar de novo o reativa. |
| **Matar Nó** | Encerra o nó de vez (não volta). |
| **Encerrar Programa** | Imprime o estado final de cada nó (papel, termo, KV e log) e fecha o programa. |

No terminal, cada linha começa com o nome do nó entre colchetes. As mensagens principais são:

- `Timeout de eleição atingido. Virando CANDIDATO.`: um seguidor ficou sem notícias do líder e iniciou uma eleição
- `Voto concedido para ...`: um nó votou no candidato
- `Venci a eleição! Tornando-me LÍDER no termo N`: o candidato recebeu a maioria dos votos e virou líder
- `(Cliente Simulado) Criando comando: ...`: o líder gerou um novo comando
- `Commit realizado no entry de índice N!`: a entrada foi gravada na maioria dos nós e confirmada
- `NÓ INTERROMPIDO`, `NÓ REATIVADO` e `NÓ MORTO PERMANENTEMENTE`: efeito dos botões da janela
## Testes

Os testes cobrem apenas a máquina de estados (`statemachine/`: banco chave-valor e applier). Eles usam um Raft falso (`tests/fake_raft.py`) e são independentes do `raft/raft.py`. Instale o pytest e rode, na raiz do projeto:

```bash
python3 -m pip install pytest
python3 -m pytest tests/ -v
```
