"""
Selective Repeat: Pipelining com retransmissão seletiva
Referência: Kurose & Ross, Seção 3.4.4, Figuras 3.23 e 3.24
IMPLEMENTAÇÃO EXTRA PARA PONTOS ADICIONAIS
"""

import socket
import threading
import time
from collections import OrderedDict
from utils.packet import GBNPacket, PacketType
from utils.logger import get_logger, PacketLogger

logger = get_logger('sr')
packet_logger = PacketLogger('sr_packets')


class SRSender:
    """Remetente Selective Repeat com timers individuais"""

    def __init__(self, port, window_size=5, timeout=1.0, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('localhost', port))
        self.socket.settimeout(0.1)

        self.channel = channel
        self.dest_addr = None

        # Parâmetros SR
        self.window_size = window_size
        self.timeout_interval = timeout

        # Estado
        self.base = 0
        self.next_seq_num = 0
        self.packets = {}  # {seq_num: packet}
        self.acked = {}  # {seq_num: bool}
        self.timers = {}  # {seq_num: Timer}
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

        logger.info(f"SR Sender: window={window_size}, timeout={timeout}s")

    def set_destination(self, host, port):
        self.dest_addr = (host, port)

    def start(self):
        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_acks, daemon=True)
        self.receive_thread.start()

    def send(self, data):
        """Envia dados com SR"""
        if isinstance(data, str):
            data = data.encode('utf-8')

        if self.start_time is None:
            self.start_time = time.time()

        self.total_bytes += len(data)

        # Aguardar espaço na janela
        while self.next_seq_num >= self.base + self.window_size:
            time.sleep(0.01)

        # Criar pacote
        packet = GBNPacket(PacketType.DATA, self.next_seq_num, data)
        self.packets[self.next_seq_num] = packet
        self.acked[self.next_seq_num] = False

        # Enviar e iniciar timer individual
        self._send_packet(packet)
        self._start_timer(self.next_seq_num)

        logger.debug(f"Enviado seq={self.next_seq_num} [janela: {self.base}-{self.base + self.window_size - 1}]")
        self.next_seq_num += 1

        return True

    def wait_for_completion(self, timeout=10.0):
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
        raw_data = packet.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, self.dest_addr)
        else:
            self.socket.sendto(raw_data, self.dest_addr)

        self.packets_sent += 1

    def _receive_acks(self):
        """Recebe ACKs individuais"""
        while self.running:
            try:
                data, addr = self.socket.recvfrom(4096)
                ack = GBNPacket.deserialize(data)

                if ack.is_corrupt():
                    continue

                if ack.packet_type == PacketType.ACK:
                    ack_num = ack.seq_num

                    # ACK individual para seq_num específico
                    if self.base <= ack_num < self.base + self.window_size:
                        if not self.acked.get(ack_num, False):
                            # Cancelar timer ANTES de marcar como confirmado
                            # (evita race condition onde timeout dispara após ACK)
                            self._stop_timer(ack_num)
                            logger.info(f"✓ ACK({ack_num}) recebido")
                            self.acked[ack_num] = True

                            # Se é o base, avançar janela
                            if ack_num == self.base:
                                # Mover janela para próximo pacote não confirmado
                                while self.base < self.next_seq_num and self.acked.get(self.base, False):
                                    # Limpar pacote confirmado
                                    if self.base in self.packets:
                                        del self.packets[self.base]
                                    if self.base in self.acked:
                                        del self.acked[self.base]
                                    self.base += 1

                                logger.debug(f"Janela avançou para base={self.base}")

                    # ACK fora da janela mas já confirmado (ACK atrasado)
                    elif ack_num < self.base:
                        logger.debug(f"ACK atrasado: {ack_num}")

            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    logger.error(f"Erro: {e}")

    def _start_timer(self, seq_num):
        """Inicia timer individual para seq_num"""
        with self.timer_lock:
            # Cancelar timer existente
            if seq_num in self.timers:
                self.timers[seq_num].cancel()

            # Criar novo timer
            timer = threading.Timer(
                self.timeout_interval,
                lambda: self._on_timeout(seq_num)
            )
            timer.daemon = True
            timer.start()
            self.timers[seq_num] = timer

    def _stop_timer(self, seq_num):
        """Para timer de seq_num"""
        with self.timer_lock:
            if seq_num in self.timers:
                timer = self.timers[seq_num]
                timer.cancel()
                del self.timers[seq_num]
                # Aguardar um pouco para garantir que o timer foi cancelado
                # (evita race condition onde o timeout dispara logo após o cancelamento)

    def _on_timeout(self, seq_num):
        """Timeout - retransmite apenas pacote específico"""
        # Remover timer de self.timers imediatamente para evitar disparos duplicados
        with self.timer_lock:
            if seq_num not in self.timers:
                # Timer já foi cancelado - não fazer nada
                return
            # Remover timer da lista ANTES de verificar estado
            # Isso previne que o mesmo timer dispare duas vezes
            timer = self.timers.pop(seq_num, None)
            if timer:
                timer.cancel()
            
            if self.acked.get(seq_num, False):
                # Pacote já foi confirmado - não retransmitir
                return
        
        self.timeouts += 1
        self.retransmissions += 1

        logger.warning(f"⏱ TIMEOUT seq={seq_num} - Retransmitindo")

        if seq_num in self.packets and not self.acked.get(seq_num, False):
            packet = self.packets[seq_num]
            packet_logger.log_retransmit(packet)
            self._send_packet(packet)
            # Reiniciar timer apenas se ainda não foi confirmado
            with self.timer_lock:
                if not self.acked.get(seq_num, False):
                    self._start_timer(seq_num)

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
        with self.timer_lock:
            for timer in self.timers.values():
                timer.cancel()
            self.timers.clear()
        if self.receive_thread:
            self.receive_thread.join(timeout=2.0)

    def close(self):
        self.stop()
        self.socket.close()


class SRReceiver:
    """Receptor Selective Repeat com buffer"""

    def __init__(self, port, window_size=5, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('localhost', port))

        self.channel = channel
        self.running = False
        self.receive_thread = None

        # Estado SR
        self.rcv_base = 0
        self.window_size = window_size
        self.buffer = {}  # Buffer para pacotes fora de ordem
        self.received_messages = []

        # Estatísticas
        self.packets_received = 0
        self.buffered_packets = 0

        logger.info(f"SR Receiver: window={window_size}")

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
                    continue

                if packet.packet_type == PacketType.DATA:
                    seq_num = packet.seq_num

                    # Dentro da janela de recepção
                    if self.rcv_base <= seq_num < self.rcv_base + self.window_size:
                        # Enviar ACK individual
                        self._send_ack(seq_num, addr)

                        # Bufferizar se fora de ordem
                        if seq_num > self.rcv_base:
                            if seq_num not in self.buffer:
                                self.buffer[seq_num] = packet.data
                                self.buffered_packets += 1
                                logger.info(f"Buffered seq={seq_num}")

                        # Se é rcv_base, entregar este e consecutivos
                        elif seq_num == self.rcv_base:
                            # Entregar pacote
                            message = packet.data.decode('utf-8')
                            self.received_messages.append(message)
                            logger.info(f"✓ Entregue seq={seq_num}")

                            self.rcv_base += 1

                            # Entregar pacotes consecutivos bufferizados
                            while self.rcv_base in self.buffer:
                                buffered_data = self.buffer.pop(self.rcv_base)
                                message = buffered_data.decode('utf-8')
                                self.received_messages.append(message)
                                logger.info(f"✓ Entregue do buffer seq={self.rcv_base}")
                                self.rcv_base += 1

                    # Fora da janela mas já confirmado
                    elif seq_num < self.rcv_base:
                        # Reenviar ACK (pode ter sido perdido)
                        self._send_ack(seq_num, addr)

            except Exception as e:
                if self.running:
                    logger.error(f"Erro: {e}")

    def _send_ack(self, seq_num, dest_addr):
        """Envia ACK individual"""
        ack = GBNPacket(PacketType.ACK, seq_num, b'')
        raw_data = ack.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, dest_addr)
        else:
            self.socket.sendto(raw_data, dest_addr)

    def get_messages(self):
        return self.received_messages.copy()

    def get_statistics(self):
        return {
            'packets_received': self.packets_received,
            'buffered_packets': self.buffered_packets,
            'messages_delivered': len(self.received_messages),
            'buffer_size': len(self.buffer)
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
        receiver = SRReceiver(5001, window_size=5, channel=channel)
        receiver.start()

        print("SR Receiver aguardando...\n")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            receiver.close()
            channel.print_statistics()

            stats = receiver.get_statistics()
            print(f"\nEstatísticas SR Receiver:")
            print(f"  Recebidos: {stats['packets_received']}")
            print(f"  Bufferizados: {stats['buffered_packets']}")
            print(f"  Mensagens: {stats['messages_delivered']}")

    else:
        channel = UnreliableChannel(loss_rate=0.1, delay_range=(0.01, 0.1))

        sender = SRSender(5000, window_size=5, timeout=1.0, channel=channel)
        sender.set_destination('localhost', 5001)
        sender.start()

        print(f"SR Sender - 100 pacotes (window={sender.window_size})\n")

        for i in range(100):
            data = f"Pacote {i:03d} - " + "X" * 100
            sender.send(data)

        print("Aguardando conclusão...")
        sender.wait_for_completion()

        sender.close()
        channel.print_statistics()

        stats = sender.get_statistics()
        print(f"\n{'=' * 50}")
        print("ESTATÍSTICAS SR (SELECTIVE REPEAT)")
        print(f"{'=' * 50}")
        print(f"Pacotes enviados: {stats['packets_sent']}")
        print(f"Retransmissões: {stats['retransmissions']}")
        print(f"Timeouts: {stats['timeouts']}")
        print(f"Taxa retransmissão: {stats['retransmission_rate']:.2%}")
        print(f"Throughput: {stats['throughput_mbps']:.3f} Mbps")
        print(f"{'=' * 50}")