"""
RDT 3.0: Adiciona timer para lidar com perda de pacotes
Referência: Kurose & Ross, Seção 3.4.1, Figuras 3.15 e 3.16
Protocolo confiável sobre canal que pode perder, corromper e atrasar pacotes
"""

import socket
import threading
import time
import struct
from utils.packet import RDTPacket, PacketType
from utils.logger import get_logger, PacketLogger, PerformanceLogger

logger = get_logger('rdt30')
packet_logger = PacketLogger('rdt30_packets')
perf_logger = PerformanceLogger('rdt30_perf')


class RDT30Sender:
    """Remetente RDT 3.0 com timer e retransmissão em timeout"""

    def __init__(self, port, timeout=2.0, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('localhost', port))
        self.socket.settimeout(0.1)  # Non-blocking receive

        self.channel = channel
        self.dest_addr = None
        self.timeout_interval = timeout

        # Estado
        self.seq_num = 0
        self.current_packet = None
        self.timer = None
        self.timer_lock = threading.Lock()
        self.ack_received = threading.Event()

        # Estatísticas
        self.packets_sent = 0
        self.retransmissions = 0
        self.timeouts = 0
        self.total_bytes_sent = 0
        self.start_time = None

        logger.info(f"RDT 3.0 Sender inicializado (timeout={timeout}s)")

    def set_destination(self, host, port):
        self.dest_addr = (host, port)

    def send(self, data):
        """Envia dados com timer para retransmissão"""
        if isinstance(data, str):
            data = data.encode('utf-8')

        if self.start_time is None:
            self.start_time = time.time()

        self.total_bytes_sent += len(data)

        # Criar pacote
        packet = RDTPacket(PacketType.DATA, seq_num=self.seq_num, data=data)
        self.current_packet = packet
        self.ack_received.clear()

        logger.info(f"Enviando pacote seq={self.seq_num}, size={len(data)}")

        # Enviar e iniciar timer
        self._send_packet(packet)
        self._start_timer()

        # Aguardar ACK ou timeout
        # O timer já está rodando, então apenas aguardamos o evento ou timeout
        timeout_elapsed = False
        
        # Aguardar até o ACK ser recebido ou timeout do timer
        # O timer vai disparar _on_timeout que vai retransmitir
        # Aguardamos até receber ACK ou até um timeout geral
        max_wait_time = self.timeout_interval * 10  # 10 tentativas de timeout
        start_wait = time.time()
        
        while not self.ack_received.is_set():
            # Verificar ACKs recebidos
            try:
                self.socket.settimeout(0.1)  # Timeout curto para não bloquear
                response_data, addr = self.socket.recvfrom(4096)
                try:
                    response = RDTPacket.deserialize(response_data)
                except (ValueError, struct.error):
                    # Pacote inválido - ignorar
                    continue

                packet_logger.log_receive(response, addr)

                # Ignorar se corrompido
                if response.is_corrupt():
                    packet_logger.log_corruption(response)
                    continue

                # Verificar se packet_type é válido
                try:
                    PacketType(response.packet_type)
                except ValueError:
                    continue

                # ACK com seq_num correto
                if response.packet_type == PacketType.ACK and \
                   response.seq_num == self.seq_num:
                    logger.info(f"✓ ACK({self.seq_num}) recebido")
                    self._stop_timer()
                    self.ack_received.set()

                    # Alternar seq_num
                    self.seq_num = 1 - self.seq_num
                    return True
                else:
                    logger.debug(f"ACK incorreto: seq={response.seq_num}, esperado={self.seq_num}")

            except socket.timeout:
                # Sem dados disponíveis, verificar timeout geral
                if time.time() - start_wait > max_wait_time:
                    timeout_elapsed = True
                    break
                continue
            except Exception as e:
                logger.debug(f"Erro recebendo: {e}")
                continue

        self._stop_timer()

        if not self.ack_received.is_set():
            if timeout_elapsed:
                logger.error(f"Falha após {max_wait_time:.1f}s de espera")
            else:
                logger.error("Falha - timeout")
            return False

        return True

    def _send_packet(self, packet):
        """Envia pacote através do canal"""
        raw_data = packet.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, self.dest_addr)
        else:
            self.socket.sendto(raw_data, self.dest_addr)

        self.packets_sent += 1
        packet_logger.log_send(packet, self.dest_addr)

    def _start_timer(self):
        """Inicia timer de retransmissão"""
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
        """Callback de timeout - retransmite pacote"""
        self.timeouts += 1
        self.retransmissions += 1

        packet_logger.log_timeout(self.seq_num)
        logger.warning(f"⏱ TIMEOUT - Retransmitindo seq={self.seq_num}")

        if self.current_packet and not self.ack_received.is_set():
            packet_logger.log_retransmit(self.current_packet)
            self._send_packet(self.current_packet)
            self._start_timer()

    def get_statistics(self):
        """Retorna estatísticas detalhadas"""
        duration = time.time() - self.start_time if self.start_time else 0
        throughput = (self.total_bytes_sent / duration) if duration > 0 else 0

        return {
            'packets_sent': self.packets_sent,
            'retransmissions': self.retransmissions,
            'timeouts': self.timeouts,
            'bytes_sent': self.total_bytes_sent,
            'duration': duration,
            'throughput_bps': throughput,
            'throughput_kbps': throughput / 1024,
            'retransmission_rate': self.retransmissions / self.packets_sent if self.packets_sent > 0 else 0
        }

    def close(self):
        self._stop_timer()
        self.socket.close()


class RDT30Receiver:
    """Receptor RDT 3.0 (igual ao 2.1)"""

    def __init__(self, port, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('localhost', port))

        self.channel = channel
        self.running = False
        self.receive_thread = None

        self.expected_seq_num = 0
        self.received_messages = []

        # Estatísticas
        self.packets_received = 0
        self.corrupted_packets = 0
        self.duplicate_packets = 0

        logger.info(f"RDT 3.0 Receiver na porta {port}")

    def start(self):
        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.receive_thread.start()

    def _receive_loop(self):
        while self.running:
            try:
                data, addr = self.socket.recvfrom(4096)
                self.packets_received += 1

                try:
                    packet = RDTPacket.deserialize(data)
                except (ValueError, struct.error) as e:
                    # Pacote inválido - não enviar ACK (simula perda)
                    logger.debug(f"Erro ao deserializar: {e}")
                    continue

                packet_logger.log_receive(packet, addr)

                if packet.is_corrupt():
                    self.corrupted_packets += 1
                    packet_logger.log_corruption(packet)
                    # Não envia resposta (simula perda de ACK)
                    continue

                if packet.packet_type == PacketType.DATA:
                    if packet.seq_num == self.expected_seq_num:
                        # Pacote esperado
                        message = packet.data.decode('utf-8')
                        self.received_messages.append(message)
                        logger.info(f"✓ Mensagem {self.expected_seq_num}: '{message}'")

                        # Enviar ACK
                        self._send_ack(self.expected_seq_num, addr)

                        # Alternar expected
                        self.expected_seq_num = 1 - self.expected_seq_num
                    else:
                        # Duplicado
                        self.duplicate_packets += 1
                        logger.warning(f"Duplicado: seq={packet.seq_num}")

                        # Reenviar ACK anterior
                        prev_seq = 1 - self.expected_seq_num
                        self._send_ack(prev_seq, addr)

            except Exception as e:
                if self.running:
                    logger.error(f"Erro: {e}")

    def _send_ack(self, seq_num, dest_addr):
        """Envia ACK"""
        ack = RDTPacket(PacketType.ACK, seq_num=seq_num, data=b'')
        raw_data = ack.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, dest_addr)
        else:
            self.socket.sendto(raw_data, dest_addr)

        packet_logger.log_ack(seq_num)

    def get_messages(self):
        return self.received_messages.copy()

    def get_statistics(self):
        return {
            'packets_received': self.packets_received,
            'corrupted_packets': self.corrupted_packets,
            'duplicate_packets': self.duplicate_packets,
            'messages_delivered': len(self.received_messages)
        }

    def stop(self):
        self.running = False
        if self.receive_thread:
            self.receive_thread.join(timeout=2.0)

    def close(self):
        self.stop()
        self.socket.close()


# Teste completo
if __name__ == "__main__":
    from utils.simulator import UnreliableChannel
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == 'receiver':
        # Canal com 15% perda de ACKs
        channel = UnreliableChannel(loss_rate=0.15, corrupt_rate=0.0,
                                   delay_range=(0.05, 0.5))
        receiver = RDT30Receiver(5001, channel=channel)
        receiver.start()

        print("Receptor RDT 3.0 aguardando...")
        print("Pressione Ctrl+C para encerrar\n")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nEncerrando...")
            receiver.close()
            channel.print_statistics()

            stats = receiver.get_statistics()
            print(f"\nEstatísticas:")
            print(f"  Pacotes: {stats['packets_received']}")
            print(f"  Corrompidos: {stats['corrupted_packets']}")
            print(f"  Duplicados: {stats['duplicate_packets']}")
            print(f"  Mensagens: {stats['messages_delivered']}")
            print(f"\nRecebidas: {receiver.get_messages()}")

    else:
        # 15% perda DATA, 15% perda ACK, atraso variável
        channel = UnreliableChannel(loss_rate=0.15, corrupt_rate=0.0,
                                   delay_range=(0.05, 0.5))

        sender = RDT30Sender(5000, timeout=2.0, channel=channel)
        sender.set_destination('localhost', 5001)

        print("Remetente RDT 3.0 - Teste com 15% perda e atraso variável\n")

        messages = [f"Mensagem {i+1}" for i in range(20)]

        perf_logger.start_measurement("RDT3.0_Transfer")

        success_count = 0
        for msg in messages:
            print(f"Enviando: {msg}")
            if sender.send(msg):
                success_count += 1
                print(f"  ✓ Confirmada\n")
            else:
                print(f"  ✗ Falhou\n")
            time.sleep(0.1)

        perf_logger.end_measurement("RDT3.0_Transfer", sender.total_bytes_sent)

        sender.close()
        channel.print_statistics()

        stats = sender.get_statistics()
        print(f"\n{'='*50}")
        print("ESTATÍSTICAS DO REMETENTE")
        print(f"{'='*50}")
        print(f"Mensagens enviadas: {success_count}/{len(messages)}")
        print(f"Pacotes enviados: {stats['packets_sent']}")
        print(f"Retransmissões: {stats['retransmissions']}")
        print(f"Timeouts: {stats['timeouts']}")
        print(f"Taxa de retransmissão: {stats['retransmission_rate']:.2%}")
        print(f"Bytes totais: {stats['bytes_sent']}")
        print(f"Duração: {stats['duration']:.2f}s")
        print(f"Throughput: {stats['throughput_kbps']:.2f} KB/s")
        print(f"{'='*50}\n")