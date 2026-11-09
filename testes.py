# inicia_nos():
# inicia nós, algum líder A (RAFT), grava algumas chaves (comandos do cliente), todos nós concordam, aplica na máq de estado 1
# verifica se máq de estado 2 e 3 tbm concordam com valores chaves

# verifica_conversao():
# logLeader = leader.log 
# for node in cluster:
# if node.log != logLeader:
# error
# else: sucess

### teste 1

# mata líder A da máq 1, continua escrevendo mais chaves

# antigo líder A volta, vira follower no termo novo e alcança o log. O KV final dos 3 nós é igual
verifica_conversao()
# # happy ending

#### teste 2
# inicia_nos()

# mata maioria dos nós, verifica se há resposta errada (nao deve haver, apenas para de responder/comitar entradas)
verifica_conversao()