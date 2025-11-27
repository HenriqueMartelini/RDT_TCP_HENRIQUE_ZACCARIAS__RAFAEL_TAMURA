"""
Go-Back-N: Protocolo com pipelining e ACKs cumulativos
Referência: Kurose & Ross, Seção 3.4.3, Figuras 3.19 e 3.20
"""

import socket
import threading
import time
import queue
from utils.packet import GBNPacket, PacketType
from utils.logger import get_logger, PacketLogger, PerformanceLogger

logger = get_logger('gbn')
packet_logger = PacketLogger('gbn_packets')
perf_logger = PerformanceLogger('gbn_perf')


class GBNSender:
    """Remetente Go-Back-N com janela deslizante"""

    def __init__(self, port, window_size=5, timeout=1.0, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(('localhost', port))
        self.socket.settimeout(0.1)

        self.channel = channel
        self.dest_addr = None

        # Parâmetros GBN
        self.window_size = window_size
        self.timeout_interval = timeout

        # Variáveis de estado
        self.base = 0  # Primeiro pacote não confirmado
        self.next_seq_num = 0  # Próximo número de sequência
        self.packets = {}  # {seq_num: packet_data}

        # Controle de timer
        self.timer = None
        self.timer_lock = threading.Lock()

        # Threads
        self.running = False
        self.receive_thread = None

        # Estatísticas
        self.packets_sent = 0
        self.retransmissions = 0
        self.timeouts = 0
        self.total_bytes = 0
        self.start_time = None

        logger.info(f"GBN Sender: window={window_size}, timeout={timeout}s")

    def set_destination(self, host, port):
        self.dest_addr = (host, port)

    def start(self):
        """Inicia thread de recepção de ACKs"""
        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_acks, daemon=True)
        self.receive_thread.start()

    def send(self, data):
        """Envia dados usando GBN com janela deslizante"""
        if isinstance(data, str):
            data = data.encode('utf-8')

        if self.start_time is None:
            self.start_time = time.time()

        self.total_bytes += len(data)

        # Aguardar espaço na janela
        while self.next_seq_num >= self.base + self.window_size:
            time.sleep(0.01)

        # Criar e armazenar pacote
        packet = GBNPacket(PacketType.DATA, self.next_seq_num, data)
        self.packets[self.next_seq_num] = packet

        # Enviar pacote
        self._send_packet(packet)

        # Se é o primeiro pacote da janela, iniciar timer
        if self.base == self.next_seq_num:
            self._start_timer()

        logger.debug(f"Enviado seq={self.next_seq_num} [janela: {self.base}-{self.base + self.window_size - 1}]")
        self.next_seq_num += 1

        return True

    def wait_for_completion(self, timeout=10.0):
        """Aguarda confirmação de todos os pacotes"""
        start = time.time()
        last_base = self.base
        no_progress_timeout = 5.0  # Se não houver progresso em 5s, considerar travado
        last_progress_time = time.time()
        
        while self.base < self.next_seq_num:
            if time.time() - start > timeout:
                logger.warning(f"Timeout aguardando conclusão (base={self.base}, next_seq={self.next_seq_num})")
                return False
            
            # Verificar se há progresso
            if self.base > last_base:
                last_base = self.base
                last_progress_time = time.time()
            elif time.time() - last_progress_time > no_progress_timeout:
                logger.warning(f"Sem progresso por {no_progress_timeout}s (base={self.base}, next_seq={self.next_seq_num}) - considerando travado")
                return False
            
            time.sleep(0.1)
        return True

    def _send_packet(self, packet):
        """Envia pacote individual"""
        raw_data = packet.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, self.dest_addr)
        else:
            self.socket.sendto(raw_data, self.dest_addr)

        self.packets_sent += 1

    def _receive_acks(self):
        """Thread para receber ACKs"""
        while self.running:
            try:
                data, addr = self.socket.recvfrom(4096)
                ack = GBNPacket.deserialize(data)

                if ack.is_corrupt():
                    packet_logger.log_corruption(ack)
                    continue

                if ack.packet_type == PacketType.ACK:
                    ack_num = ack.seq_num
                    packet_logger.log_ack(ack_num)

                    # ACK cumulativo - confirma até ack_num
                    if ack_num >= self.base:
                        logger.info(f"✓ ACK({ack_num}) recebido - janela avança")
                        self.base = ack_num + 1

                        # Limpar pacotes confirmados
                        for seq in list(self.packets.keys()):
                            if seq <= ack_num:
                                del self.packets[seq]

                        # Gerenciar timer
                        if self.base == self.next_seq_num:
                            # Todos confirmados
                            self._stop_timer()
                        else:
                            # Ainda há pacotes não confirmados
                            self._start_timer()

            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    logger.error(f"Erro recebendo ACK: {e}")

    def _start_timer(self):
        """Inicia timer para o pacote mais antigo"""
        with self.timer_lock:
            if self.timer is not None:
                self.timer.cancel()

            self.timer = threading.Timer(self.timeout_interval, self._on_timeout)
            self.timer.daemon = True
            self.timer.start()

    def _stop_timer(self):
        """Para timer"""
        with self.timer_lock:
            if self.timer is not None:
                self.timer.cancel()
                self.timer = None

    def _on_timeout(self):
        """Timeout - retransmite todos os pacotes na janela"""
        self.timeouts += 1

        logger.warning(f"⏱ TIMEOUT - Retransmitindo janela [base={self.base}]")

        # Retransmitir todos os pacotes de base até next_seq_num-1
        for seq_num in range(self.base, self.next_seq_num):
            if seq_num in self.packets:
                packet = self.packets[seq_num]
                packet_logger.log_retransmit(packet)
                self._send_packet(packet)
                self.retransmissions += 1

        # Reiniciar timer
        self._start_timer()

    def get_statistics(self):
        duration = time.time() - self.start_time if self.start_time else 1
        throughput = (self.total_bytes / duration) if duration > 0 else 0

        return {
            'packets_sent': self.packets_sent,
            'retransmissions': self.retransmissions,
            'timeouts': self.timeouts,
            'window_size': self.window_size,
            'bytes_sent': self.total_bytes,
            'duration': duration,
            'throughput_kbps': throughput / 1024,
            'throughput_mbps': (throughput * 8) / (1024 * 1024),
            'retransmission_rate': self.retransmissions / self.packets_sent if self.packets_sent > 0 else 0
        }

    def stop(self):
        self.running = False
        self._stop_timer()
        if self.receive_thread:
            self.receive_thread.join(timeout=2.0)

    def close(self):
        self.stop()
        self.socket.close()


class GBNReceiver:
    """Receptor Go-Back-N"""

    def __init__(self, port, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(('localhost', port))

        self.channel = channel
        self.running = False
        self.receive_thread = None

        # Estado
        self.expected_seq_num = 0
        self.received_messages = []

        # Estatísticas
        self.packets_received = 0
        self.out_of_order = 0

        logger.info(f"GBN Receiver na porta {port}")

    def start(self):
        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.receive_thread.start()

    def _receive_loop(self):
        while self.running:
            try:
                data, addr = self.socket.recvfrom(4096)
                self.packets_received += 1

                packet = GBNPacket.deserialize(data)

                if packet.is_corrupt():
                    packet_logger.log_corruption(packet)
                    # Reenviar último ACK
                    if self.expected_seq_num > 0:
                        self._send_ack(self.expected_seq_num - 1, addr)
                    continue

                if packet.packet_type == PacketType.DATA:
                    seq_num = packet.seq_num

                    if seq_num == self.expected_seq_num:
                        # Pacote esperado - em ordem
                        message = packet.data.decode('utf-8')
                        self.received_messages.append(message)
                        logger.info(f"✓ Seq {seq_num} recebido: '{message[:30]}...'")

                        # Enviar ACK cumulativo
                        self._send_ack(self.expected_seq_num, addr)
                        self.expected_seq_num += 1

                    else:
                        # Fora de ordem - descartar
                        self.out_of_order += 1
                        logger.warning(f"Fora de ordem: seq={seq_num}, esperado={self.expected_seq_num}")

                        # Reenviar ACK do último pacote em ordem
                        if self.expected_seq_num > 0:
                            self._send_ack(self.expected_seq_num - 1, addr)

            except Exception as e:
                if self.running:
                    logger.error(f"Erro: {e}")

    def _send_ack(self, seq_num, dest_addr):
        """Envia ACK cumulativo"""
        ack = GBNPacket(PacketType.ACK, seq_num, b'')
        raw_data = ack.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, dest_addr)
        else:
            self.socket.sendto(raw_data, dest_addr)

        logger.debug(f"ACK({seq_num}) enviado")

    def get_messages(self):
        return self.received_messages.copy()

    def get_statistics(self):
        return {
            'packets_received': self.packets_received,
            'out_of_order': self.out_of_order,
            'messages_delivered': len(self.received_messages)
        }

    def stop(self):
        self.running = False
        if self.receive_thread:
            self.receive_thread.join(timeout=2.0)

    def close(self):
        self.stop()
        self.socket.close()


# Teste
if __name__ == "__main__":
    from utils.simulator import UnreliableChannel
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == 'receiver':
        channel = UnreliableChannel(loss_rate=0.1, delay_range=(0.01, 0.1))
        receiver = GBNReceiver(5001, channel=channel)
        receiver.start()

        print("GBN Receiver aguardando...\n")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            receiver.close()
            channel.print_statistics()

            stats = receiver.get_statistics()
            print(f"\nEstatísticas:")
            print(f"  Recebidos: {stats['packets_received']}")
            print(f"  Fora de ordem: {stats['out_of_order']}")
            print(f"  Mensagens: {stats['messages_delivered']}")

    else:
        channel = UnreliableChannel(loss_rate=0.1, delay_range=(0.01, 0.1))

        sender = GBNSender(5000, window_size=5, timeout=1.0, channel=channel)
        sender.set_destination('localhost', 5001)
        sender.start()

        print(f"GBN Sender - Enviando 100 pacotes (window={sender.window_size})\n")

        for i in range(100):
            data = f"Pacote {i:03d} - " + "X" * 100
            sender.send(data)

        print("Aguardando conclusão...")
        sender.wait_for_completion()

        sender.close()
        channel.print_statistics()

        stats = sender.get_statistics()
        print(f"\n{'=' * 50}")
        print("ESTATÍSTICAS GBN")
        print(f"{'=' * 50}")
        print(f"Pacotes enviados: {stats['packets_sent']}")
        print(f"Retransmissões: {stats['retransmissions']}")
        print(f"Timeouts: {stats['timeouts']}")
        print(f"Taxa retransmissão: {stats['retransmission_rate']:.2%}")
        print(f"Bytes: {stats['bytes_sent']}")
        print(f"Duração: {stats['duration']:.2f}s")
        print(f"Throughput: {stats['throughput_mbps']:.3f} Mbps")
        print(f"{'=' * 50}")