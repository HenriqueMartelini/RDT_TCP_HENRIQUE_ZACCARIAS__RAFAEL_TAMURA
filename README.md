# Projeto Redes de Computadores - EFC 02

Implementação de protocolos RDT (2.0, 2.1, 3.0), Go-Back-N, Selective Repeat e TCP simplificado sobre UDP.

---

## Requisitos

- **Python 3.8 ou superior**
- Bibliotecas padrão do Python (não requer instalações adicionais)

---

## Instalação

```bash
# Navegar até o diretório do projeto
cd projeto_redes

# Verificar Python
python3 --version
```

---

## Execução dos Testes

### Executar todos os testes (recomendado)

```bash
python3 run_tests.py
```

Este comando executa todos os 11 testes automatizados e mostra os resultados.

**Tempo estimado:** 1-2 minutos

### Executar testes por fase

```bash
# Fase 1 (RDT)
python3 -m testes.test_fase1

# Fase 2 (GBN/SR)
python3 -m testes.test_fase2

# Fase 3 (TCP)
python3 -m testes.test_fase3
```

### Gerar log completo dos testes

```bash
python3 gerar_log_testes.py
```

O log será salvo em `log_testes_YYYYMMDD_HHMMSS.txt`

---

## Execução Manual

### Fase 1: RDT

**Terminal 1 (Receiver):**
```bash
python3 -m fase1.rdt20 receiver
python3 -m fase1.rdt21 receiver
python3 -m fase1.rdt30 receiver
```

**Terminal 2 (Sender):**
```bash
python3 -m fase1.rdt20
python3 -m fase1.rdt21
python3 -m fase1.rdt30
```

### Fase 2: Janela Deslizante

**Terminal 1 (Receiver):**
```bash
python3 -m fase2.gbn receiver
python3 -m fase2.sr receiver
```

**Terminal 2 (Sender):**
```bash
python3 -m fase2.gbn
python3 -m fase2.sr
```

### Fase 3: TCP

**Terminal 1 (Servidor):**
```python
from fase3.tcp_socket import SimpleTCPSocket

server = SimpleTCPSocket(port=8000)
server.listen()
conn = server.accept()
data = conn.recv(4096)
conn.close()
```

**Terminal 2 (Cliente):**
```python
from fase3.tcp_socket import SimpleTCPSocket

client = SimpleTCPSocket()
client.connect(('127.0.0.1', 8000))
client.send(b"Hello, Server!")
client.close()
```

---

## Troubleshooting

### Porta já em uso

```bash
# Encontrar processo
lsof -i :8000  # macOS/Linux

# Matar processo
kill -9 <PID>
```

### ModuleNotFoundError

```bash
# Certifique-se de estar no diretório raiz
cd projeto_redes

# Execute com python3 -m
python3 -m testes.test_completo
```

### Testes travando

Aguarde o timeout (30-60 segundos). Verifique se não há outros processos usando as portas.

---

**Documentação completa:** Ver `relatorio_final.tex`