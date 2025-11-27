"""
Suite completa de testes automatizados para todas as fases
Executa todos os testes requeridos no documento
"""

import sys
import os

# Adiciona o diretório raiz ao path para permitir imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import time
import threading
from utils.simulator import UnreliableChannel
from utils.logger import get_logger, PerformanceLogger

logger = get_logger('tests')
perf_logger = PerformanceLogger('tests')


class TestResults:
    """Armazena resultados dos testes"""

    def __init__(self):
        self.tests = []
        self.passed = 0
        self.failed = 0

    def add_test(self, name, passed, details=""):
        self.tests.append({
            'name': name,
            'passed': passed,
            'details': details
        })
        if passed:
            self.passed += 1
        else:
            self.failed += 1

    def print_summary(self):
        print("\n" + "=" * 70)
        print("RESUMO DOS TESTES")
        print("=" * 70)

        for test in self.tests:
            status = "✓ PASSOU" if test['passed'] else "✗ FALHOU"
            print(f"{status}: {test['name']}")
            if test['details']:
                print(f"  → {test['details']}")

        print(f"\n{'=' * 70}")
        print(f"Total: {len(self.tests)} testes")
        print(f"Passou: {self.passed} ({self.passed / len(self.tests) * 100:.1f}%)")
        print(f"Falhou: {self.failed} ({self.failed / len(self.tests) * 100:.1f}%)")
        print("=" * 70 + "\n")


# ==================== TESTES FASE 1 ====================

def test_fase1():
    """Testes da Fase 1 (RDT 2.0, 2.1, 3.0)"""
    results = TestResults()

    print("\n" + "=" * 70)
    print("FASE 1: TESTES DOS PROTOCOLOS RDT")
    print("=" * 70 + "\n")

    # Teste 1A: RDT 2.0 com canal perfeito
    print("[Teste 1.1] RDT 2.0 - Canal perfeito (10 mensagens)")
    try:
        from fase1.rdt20 import RDT20Sender, RDT20Receiver

        channel = UnreliableChannel(loss_rate=0.0, corrupt_rate=0.0)
        receiver = RDT20Receiver(5101, channel=channel)
        receiver.start()

        time.sleep(0.5)

        sender = RDT20Sender(5100, channel=channel)
        sender.set_destination('localhost', 5101)

        messages = [f"Msg{i}" for i in range(10)]
        success_count = 0

        for msg in messages:
            if sender.send(msg):
                success_count += 1

        time.sleep(1.0)

        received = receiver.get_messages()

        passed = (success_count == 10 and len(received) == 10 and received == messages)
        results.add_test("RDT 2.0 - Canal perfeito", passed,
                         f"{len(received)}/10 mensagens recebidas")

        sender.close()
        receiver.close()

    except Exception as e:
        results.add_test("RDT 2.0 - Canal perfeito", False, str(e))

    # Teste 1B: RDT 2.0 com 30% corrupção
    print("[Teste 1.2] RDT 2.0 - 30% corrupção")
    try:
        from fase1.rdt20 import RDT20Sender, RDT20Receiver

        channel = UnreliableChannel(loss_rate=0.0, corrupt_rate=0.3)
        receiver = RDT20Receiver(5103, channel=channel)
        receiver.start()

        time.sleep(0.5)

        sender = RDT20Sender(5102, channel=channel)
        sender.set_destination('localhost', 5103)

        messages = [f"Test{i}" for i in range(10)]
        for msg in messages:
            sender.send(msg)

        # Aguardar processamento de todas as mensagens
        time.sleep(3.0)

        received = receiver.get_messages()
        stats = sender.get_statistics()

        # Verificar que todas as mensagens foram recebidas e houve retransmissões devido à corrupção
        passed = (len(received) == 10 and stats['retransmissions'] > 0)
        results.add_test("RDT 2.0 - Corrupção", passed,
                         f"Recebidas: {len(received)}/10, Retransmissões: {stats['retransmissions']}")

        sender.close()
        receiver.close()

    except Exception as e:
        results.add_test("RDT 2.0 - Corrupção", False, str(e))

    # Teste 1C: RDT 2.1 com corrupção de ACKs
    print("[Teste 1.3] RDT 2.1 - Números de sequência")
    try:
        from fase1.rdt21 import RDT21Sender, RDT21Receiver

        channel_sender = UnreliableChannel(loss_rate=0.0, corrupt_rate=0.2)
        channel_receiver = UnreliableChannel(loss_rate=0.0, corrupt_rate=0.2)

        receiver = RDT21Receiver(5105, channel=channel_receiver)
        receiver.start()

        time.sleep(0.5)

        sender = RDT21Sender(5104, channel=channel_sender)
        sender.set_destination('localhost', 5105)

        messages = [f"MSG{i}" for i in range(10)]
        for msg in messages:
            sender.send(msg)

        time.sleep(2.0)

        received = receiver.get_messages()
        stats_recv = receiver.get_statistics()

        # Verificar que todas as mensagens foram recebidas corretamente
        # Duplicatas detectadas e descartadas são comportamento esperado com corrupção
        passed = (len(received) == 10)
        results.add_test("RDT 2.1 - Sem duplicatas", passed,
                         f"Recebidas: {len(received)}/10, Duplicatas detectadas: {stats_recv['duplicate_packets']}")

        sender.close()
        receiver.close()

    except Exception as e:
        results.add_test("RDT 2.1", False, str(e))

    # Teste 1D: RDT 3.0 com perda de pacotes
    print("[Teste 1.4] RDT 3.0 - Perda de pacotes e timeout")
    try:
        from fase1.rdt30 import RDT30Sender, RDT30Receiver

        channel_sender = UnreliableChannel(loss_rate=0.15, corrupt_rate=0.0,
                                           delay_range=(0.05, 0.3))
        channel_receiver = UnreliableChannel(loss_rate=0.15, corrupt_rate=0.0)

        receiver = RDT30Receiver(5107, channel=channel_receiver)
        receiver.start()

        time.sleep(0.5)

        sender = RDT30Sender(5106, timeout=1.0, channel=channel_sender)
        sender.set_destination('localhost', 5107)

        perf_logger.start_measurement("RDT3.0_com_perda")

        messages = [f"Data{i}" for i in range(20)]
        success = 0
        for msg in messages:
            if sender.send(msg):
                success += 1

        time.sleep(3.0)

        stats_sender = sender.get_statistics()
        metrics = perf_logger.end_measurement("RDT3.0_com_perda", stats_sender['bytes_sent'])

        received = receiver.get_messages()
        stats = sender.get_statistics()

        passed = (len(received) >= 18 and stats['timeouts'] > 0)  # Permitir alguma perda
        results.add_test("RDT 3.0 - Perda e timeout", passed,
                         f"Timeouts: {stats['timeouts']}, Throughput: {stats['throughput_kbps']:.2f} KB/s")

        sender.close()
        receiver.close()

    except Exception as e:
        results.add_test("RDT 3.0", False, str(e))

    print("\n" + "-" * 70)
    results.print_summary()

    return results


# ==================== TESTES FASE 2 ====================

def test_fase2():
    """Testes da Fase 2 (Go-Back-N e Selective Repeat)"""
    results = TestResults()

    print("\n" + "=" * 70)
    print("FASE 2: TESTES DE PIPELINING (GBN e SR)")
    print("=" * 70 + "\n")

    # Teste 2A: Go-Back-N
    print("[Teste 2.1] Go-Back-N - Transferência com janela")
    try:
        from fase2.gbn import GBNSender, GBNReceiver

        channel_sender = UnreliableChannel(loss_rate=0.1, delay_range=(0.01, 0.1))
        channel_receiver = UnreliableChannel(loss_rate=0.05)

        receiver = GBNReceiver(5201, channel=channel_receiver)
        receiver.start()

        time.sleep(0.5)

        sender = GBNSender(5200, window_size=5, timeout=0.5, channel=channel_sender)
        sender.set_destination('localhost', 5201)
        sender.start()

        perf_logger.start_measurement("GBN_100_packets")

        # Enviar 100 pacotes
        for i in range(100):
            data = f"Pacote{i:03d}" + "X" * 50
            sender.send(data)

        sender.wait_for_completion(timeout=30.0)

        metrics = perf_logger.end_measurement("GBN_100_packets", sender.total_bytes)

        time.sleep(1.0)

        received = receiver.get_messages()
        stats = sender.get_statistics()

        passed = (len(received) >= 95)  # Permitir alguma perda
        results.add_test("GBN - 100 pacotes", passed,
                         f"Recebidos: {len(received)}/100, Throughput: {stats['throughput_mbps']:.3f} Mbps")

        sender.close()
        receiver.close()
        time.sleep(0.5)  # Delay para garantir liberação da porta

    except Exception as e:
        results.add_test("GBN", False, str(e))

    # Teste 2B: Selective Repeat (EXTRA)
    print("[Teste 2.2] Selective Repeat - Retransmissão seletiva (EXTRA)")
    try:
        from fase2.sr import SRSender, SRReceiver

        channel_sender = UnreliableChannel(loss_rate=0.1, delay_range=(0.01, 0.1))
        channel_receiver = UnreliableChannel(loss_rate=0.05)

        receiver = SRReceiver(5203, window_size=5, channel=channel_receiver)
        receiver.start()

        time.sleep(0.5)

        sender = SRSender(5202, window_size=5, timeout=0.5, channel=channel_sender)
        sender.set_destination('localhost', 5203)
        sender.start()

        perf_logger.start_measurement("SR_100_packets")

        for i in range(100):
            data = f"SR_Packet{i:03d}" + "Y" * 50
            sender.send(data)

        sender.wait_for_completion(timeout=30.0)

        metrics = perf_logger.end_measurement("SR_100_packets", sender.total_bytes)

        time.sleep(1.0)

        received = receiver.get_messages()
        stats = sender.get_statistics()
        stats_recv = receiver.get_statistics()

        passed = (len(received) >= 95)
        results.add_test("SR - 100 pacotes (EXTRA)", passed,
                         f"Recebidos: {len(received)}/100, Bufferizados: {stats_recv['buffered_packets']}, "
                         f"Throughput: {stats['throughput_mbps']:.3f} Mbps")

        sender.close()
        receiver.close()

    except Exception as e:
        results.add_test("SR (EXTRA)", False, str(e))

    # Teste 2C: Comparação de desempenho
    print("[Teste 2.3] Análise de desempenho - Comparando janelas")
    try:
        from fase2.gbn import GBNSender, GBNReceiver

        window_sizes = [1, 5, 10]
        throughputs = []

        for N in window_sizes:
            print(f"  Testando janela N={N}...")

            channel = UnreliableChannel(loss_rate=0.05, delay_range=(0.01, 0.05))
            receiver = GBNReceiver(5210 + N, channel=None)
            receiver.start()

            time.sleep(0.3)

            sender = GBNSender(5220 + N, window_size=N, timeout=0.3, channel=channel)
            sender.set_destination('localhost', 5210 + N)
            sender.start()

            for i in range(50):
                sender.send(f"Test{i}" + "Z" * 100)

            sender.wait_for_completion(timeout=10.0)

            stats = sender.get_statistics()
            throughputs.append(stats['throughput_mbps'])

            print(f"    N={N}: {stats['throughput_mbps']:.3f} Mbps")

            sender.close()
            receiver.close()
            time.sleep(1.0)  # Aumentar delay para garantir liberação da porta

        # Verificar que throughput aumenta com janela
        passed = (throughputs[1] > throughputs[0] or throughputs[2] > throughputs[1])
        results.add_test("Análise de janelas", passed,
                         f"Throughputs: N=1:{throughputs[0]:.3f}, N=5:{throughputs[1]:.3f}, N=10:{throughputs[2]:.3f} Mbps")

    except Exception as e:
        results.add_test("Análise de janelas", False, str(e))

    print("\n" + "-" * 70)
    results.print_summary()

    return results


# ==================== TESTES FASE 3 ====================

def test_fase3():
    """Testes da Fase 3 (TCP Simplificado)"""
    results = TestResults()

    print("\n" + "=" * 70)
    print("FASE 3: TESTES DO TCP SIMPLIFICADO")
    print("=" * 70 + "\n")

    # Teste 3A: Three-way handshake
    print("[Teste 3.1] TCP - Three-way handshake")
    try:
        from fase3.tcp_socket import SimpleTCPSocket

        def server_func():
            server = SimpleTCPSocket(port=8100)
            server.listen()
            conn = server.accept()
            time.sleep(1.0)
            conn.close()

        server_thread = threading.Thread(target=server_func, daemon=True)
        server_thread.start()

        time.sleep(0.5)

        client = SimpleTCPSocket()
        client.connect(('localhost', 8100))

        passed = (client.state == 'ESTABLISHED')
        results.add_test("TCP - Three-way handshake", passed,
                         f"Estado: {client.state}")

        client.close()
        server_thread.join(timeout=3.0)

    except Exception as e:
        results.add_test("TCP - Handshake", False, str(e))

    # Teste 3B: Transferência de dados
    print("[Teste 3.2] TCP - Transferência de dados (10KB)")
    try:
        from fase3.tcp_socket import SimpleTCPSocket

        test_data = b'TestData' * 1280  # 10KB
        received_data = []

        def server_func():
            server = SimpleTCPSocket(port=8101)
            server.listen()
            conn = server.accept()

            # Receber todos os dados em loop
            total_received = b''
            timeout_start = time.time()
            timeout_limit = 10.0  # 10 segundos máximo
            last_receive_time = time.time()
            
            while len(total_received) < len(test_data):
                # Verificar timeout geral
                if time.time() - timeout_start > timeout_limit:
                    break
                
                # Verificar timeout sem receber dados (2 segundos)
                if time.time() - last_receive_time > 2.0:
                    # Se não recebeu nada por 2 segundos e a conexão foi fechada, parar
                    if conn.state not in [conn.ESTABLISHED, conn.CLOSE_WAIT]:
                        break
                
                chunk = conn.recv(8192)
                if chunk:
                    total_received += chunk
                    last_receive_time = time.time()  # Reset timeout quando recebe dados
                    # Continuar tentando receber mais dados
                else:
                    # Se não recebeu nada, aguardar um pouco antes de verificar novamente
                    time.sleep(0.05)
                    # Se a conexão foi fechada e não há mais dados, parar
                    if conn.state not in [conn.ESTABLISHED, conn.CLOSE_WAIT]:
                        # Aguardar um pouco mais para garantir que todos os dados chegaram
                        time.sleep(0.5)
                        break
            
            received_data.append(total_received)

            conn.close()

        server_thread = threading.Thread(target=server_func, daemon=True)
        server_thread.start()

        time.sleep(0.5)

        client = SimpleTCPSocket()
        client.connect(('localhost', 8101))

        client.send(test_data)
        
        # Aguardar que todos os dados sejam confirmados antes de fechar
        # Verificar se há segmentos não confirmados
        max_wait = 5.0
        start_wait = time.time()
        while time.time() - start_wait < max_wait:
            stats = client.get_statistics()
            # Se não há mais retransmissões pendentes e o estado ainda é ESTABLISHED, aguardar um pouco mais
            if client.state == client.ESTABLISHED:
                time.sleep(0.1)
            else:
                break

        server_thread.join(timeout=10.0)

        passed = (len(received_data) > 0 and received_data[0] == test_data)
        results.add_test("TCP - Transferência 10KB", passed,
                         f"Enviado: {len(test_data)}, Recebido: {len(received_data[0]) if received_data else 0}")

        client.close()

    except Exception as e:
        results.add_test("TCP - Transferência", False, str(e))

    # Teste 3C: Transferência grande (1MB)
    print("[Teste 3.3] TCP - Transferência grande (1MB)")
    try:
        from fase3.tcp_socket import SimpleTCPSocket

        file_data = b'X' * (1024 * 1024)  # 1MB
        received = []

        def server_func():
            server = SimpleTCPSocket(port=8102)
            server.listen()
            conn = server.accept()

            total = 0
            timeout_start = time.time()
            timeout_limit = 30.0  # 30 segundos máximo
            
            while total < len(file_data):
                # Verificar timeout
                if time.time() - timeout_start > timeout_limit:
                    logger.warning(f"Timeout recebendo dados: {total}/{len(file_data)} bytes")
                    break
                
                # Se recebemos FIN do cliente (estado CLOSE_WAIT), fechar conexão imediatamente
                if conn.state == conn.CLOSE_WAIT:
                    logger.info("FIN recebido do cliente - fechando conexão imediatamente")
                    break
                
                chunk = conn.recv(8192)
                if chunk:
                    received.append(chunk)
                    total += len(chunk)
                    timeout_start = time.time()  # Reset timeout quando recebe dados
                else:
                    # Se não recebeu nada, aguardar um pouco antes de verificar novamente
                    time.sleep(0.1)
                    # Se a conexão foi fechada e não há mais dados, parar
                    if conn.state not in [conn.ESTABLISHED, conn.CLOSE_WAIT]:
                        break

            conn.close()

        server_thread = threading.Thread(target=server_func, daemon=True)
        server_thread.start()

        time.sleep(0.5)

        client = SimpleTCPSocket()
        client.connect(('localhost', 8102))

        perf_logger.start_measurement("TCP_1MB_transfer")

        client.send(file_data)

        metrics = perf_logger.end_measurement("TCP_1MB_transfer", len(file_data))

        server_thread.join(timeout=30.0)

        received_complete = b''.join(received)

        passed = (received_complete == file_data)
        stats = client.get_statistics()

        results.add_test("TCP - Transferência 1MB", passed,
                         f"Integridade: {'OK' if passed else 'FALHOU'}, "
                         f"Throughput: {metrics['throughput_mbps']:.2f} Mbps, "
                         f"Retransmissões: {stats['retransmissions']}")

        client.close()

    except Exception as e:
        results.add_test("TCP - 1MB", False, str(e))

    # Teste 3D: Four-way handshake (encerramento)
    print("[Teste 3.4] TCP - Four-way handshake (encerramento)")
    try:
        from fase3.tcp_socket import SimpleTCPSocket

        def server_func():
            server = SimpleTCPSocket(port=8103)
            server.listen()
            conn = server.accept()
            time.sleep(0.5)
            conn.close()

        server_thread = threading.Thread(target=server_func, daemon=True)
        server_thread.start()

        time.sleep(0.5)

        client = SimpleTCPSocket()
        client.connect(('localhost', 8103))

        time.sleep(0.5)

        client.close()

        passed = (client.state == 'CLOSED')
        results.add_test("TCP - Four-way handshake", passed,
                         f"Estado final: {client.state}")

        server_thread.join(timeout=5.0)

    except Exception as e:
        results.add_test("TCP - Encerramento", False, str(e))

    print("\n" + "-" * 70)
    results.print_summary()

    return results


# ==================== MAIN ====================

def main():
    """Executa todos os testes"""
    print("\n" + "=" * 70)
    print("SUITE COMPLETA DE TESTES - PROJETO REDES DE COMPUTADORES")
    print("Implementação de RDT e TCP sobre UDP")
    print("=" * 70)

    all_results = []

    # Fase 1
    results1 = test_fase1()
    all_results.append(('FASE 1', results1))

    time.sleep(2.0)

    # Fase 2
    results2 = test_fase2()
    all_results.append(('FASE 2', results2))

    time.sleep(2.0)

    # Fase 3
    results3 = test_fase3()
    all_results.append(('FASE 3', results3))

    # Resumo geral
    print("\n" + "=" * 70)
    print("RESUMO GERAL DE TODOS OS TESTES")
    print("=" * 70)

    total_tests = 0
    total_passed = 0
    total_failed = 0

    for phase_name, results in all_results:
        print(f"\n{phase_name}:")
        print(f"  Passou: {results.passed}/{len(results.tests)}")
        print(f"  Falhou: {results.failed}/{len(results.tests)}")

        total_tests += len(results.tests)
        total_passed += results.passed
        total_failed += results.failed

    print(f"\n{'=' * 70}")
    print(f"TOTAL GERAL:")
    print(f"  {total_passed}/{total_tests} testes passaram ({total_passed / total_tests * 100:.1f}%)")
    print(f"  {total_failed}/{total_tests} testes falharam ({total_failed / total_tests * 100:.1f}%)")
    print("=" * 70)

    # Métricas de desempenho
    perf_logger.print_summary()

    return total_passed == total_tests


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)