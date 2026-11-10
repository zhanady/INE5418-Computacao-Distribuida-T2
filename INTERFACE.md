# Interface Raft ↔ Máquina de Estados

Interface entre o **P3 (Raft)** e o **P4 (máquina de estados)**.

ideia: **o Raft decide a ordem dos comandos, a máquina de estados executa.**

```
cliente ──► propose() ──► [Raft replica e commita] ──► advance() ──► aplica ──► resposta
                              (P3)                              (P4)
```

---

## 1. Entrada do log

```python
{"index": 7, "term": 2, "command": {...}}
```

- `index`: posição no log. **Começa em 1.**
- `term`: mandato do líder que criou a entrada.
- `command`: o pedido do cliente. O Raft não olha o conteúdo, só replica.

## 2. Comando

Um `dict` que possa ser convertido em JSON (vai trafegar pela rede).

```python
{"op": "set", "key": "x", "value": 5, "client_id": "c1", "seq": 3}
```

- `op`: `set`, `get`, `delete`, `incr` ou `cas`
- `key` / `value`: o que a operação usa
- `expected`: só no `cas`. Valor que a chave precisa ter para ser trocada.
- `client_id` + `seq`: identificam o pedido. Se o cliente reenviar o mesmo pedido, ele não é executado duas vezes.

Exemplo de `cas`:

```python
{"op": "cas", "key": "x", "expected": 5, "value": 10, "client_id": "c1", "seq": 4}
```

| `op` | Campos | Resultado |
|---|---|---|
| `set` | `key`, `value` | `{"ok": True}` |
| `get` | `key` | `{"ok": True, "value": ...}` (`None` se a chave não existe) |
| `delete` | `key` | `{"ok": True, "deleted": True/False}` |
| `incr` | `key`, `value` (opcional, padrão 1) | `{"ok": True, "value": novo}`. Só com inteiros. Chave que não existe vale 0. |
| `cas` | `key`, `expected`, `value` | `{"ok": True, "swapped": True}` ou `{"ok": True, "swapped": False, "value": atual}` |

- O `get` também passa pelo log. Assim a leitura só é respondida depois do commit.
- Pedido com `seq` menor que o último já executado daquele cliente devolve erro.

---

## 3. O que o P3 entrega

| Função | O que faz |
|---|---|
| `propose(command) -> (index, term)` | Coloca o comando no log e devolve onde ele ficou. Não espera o commit. Se o nó não for líder, lança `NotLeader`. |
| `get_entry(index) -> entrada` | Devolve a entrada naquela posição. |
| chamar `applier.advance(commit_index)` | Toda vez que o `commit_index` aumentar. É a única linha de integração. |

- `advance` precisa ser chamado **no líder e nos seguidores** (quando o `leaderCommit` recebido fizer o `commit_index` subir). Senão as réplicas não ficam iguais.
- Chamar `advance` **fora do lock do Raft**, ou usar `threading.RLock`. O `advance` chama `get_entry`, e se os dois usarem o mesmo `Lock` o nó trava.

## 4. O que o P4 entrega

| Função | O que faz |
|---|---|
| `advance(commit_index)` | Aplica, em ordem, tudo de `last_applied + 1` até `commit_index`. Chamar duas vezes com o mesmo valor não aplica nada de novo. |
| `wait(index, term, timeout=5.0) -> resultado` | Bloqueia até a entrada `index` ser aplicada e devolve o resultado. Se o `term` da entrada aplicada for diferente do esperado, devolve erro (outro líder sobrescreveu o pedido, o cliente deve tentar de novo). Se passar do `timeout`, devolve `{"error": "timeout esperando commit"}`. |

---

## 5. Regras

- Só entradas **commitadas** são aplicadas. 
- A aplicação é **determinística**.
- Comando inválido **não lança exceção**: devolve `{"error": "..."}`. Todas as réplicas precisam se comportar igual.

