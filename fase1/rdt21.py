"""
RDT 2.1: Adiciona números de sequência alternantes (0 e 1)
Referência: Kurose & Ross, Seção 3.4.1, Figuras 3.11 e 3.12
Resolve o problema de ACKs/NAKs corrompidos
"""

import socket
import threading
import time
import struct
from utils.packet import RDTPacket, PacketType
from utils.logger import get_logger, PacketLogger

logger = get_logger('rdt21')
packet_logger = PacketLogger('rdt21_packets')


class RDT21Sender:
    """Remetente RDT 2.1 com números de sequência alternantes"""

    def __init__(self, port, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('localhost', port))
        self.socket.settimeout(5.0)

        self.channel = channel
        self.dest_addr = None

        # Estado com número de sequência
        self.seq_num = 0  # Alterna entre 0 e 1
        self.state = f'WAIT_CALL_{self.seq_num}'
        self.current_packet = None

        # Estatísticas
        self.packets_sent = 0
        self.retransmissions = 0
        self.ack_corrupted = 0

        logger.info(f"RDT 2.1 Sender inicializado na porta {port}")

    def set_destination(self, host, port):
        self.dest_addr = (host, port)
        logger.info(f"Destino: {self.dest_addr}")

    def send(self, data):
        """Envia dados com número de sequência"""
        if isinstance(data, str):
            data = data.encode('utf-8')

        # Criar pacote com seq_num atual
        packet = RDTPacket(PacketType.DATA, seq_num=self.seq_num, data=data)
        self.current_packet = packet
        self.state = f'WAIT_ACK_{self.seq_num}'

        logger.info(f"Enviando com seq_num={self.seq_num}")
        self._send_packet(packet)

        # Aguardar ACK correto
        while self.state == f'WAIT_ACK_{self.seq_num}':
            try:
                response_data, addr = self.socket.recvfrom(4096)
                try:
                    response = RDTPacket.deserialize(response_data)
                except (ValueError, struct.error) as e:
                    # Pacote corrompido ou inválido - retransmitir
                    logger.warning(f"Erro ao deserializar resposta: {e} - Retransmitindo")
                    self.retransmissions += 1
                    self._send_packet(self.current_packet)
                    continue

                packet_logger.log_receive(response, addr)

                # Se ACK/NAK corrompido, retransmitir
                if response.is_corrupt():
                    self.ack_corrupted += 1
                    packet_logger.log_corruption(response)
                    logger.warning("ACK/NAK corrompido - Retransmitindo")
                    self.retransmissions += 1
                    self._send_packet(self.current_packet)
                    continue

                # Verificar se packet_type é válido
                try:
                    PacketType(response.packet_type)
                except ValueError:
                    # Tipo inválido - tratar como corrompido
                    logger.warning(f"Tipo de pacote inválido: {response.packet_type} - Retransmitindo")
                    self.retransmissions += 1
                    self._send_packet(self.current_packet)
                    continue

                # ACK com número de sequência correto
                if response.packet_type == PacketType.ACK and response.seq_num == self.seq_num:
                    logger.info(f"ACK({self.seq_num}) recebido - Sucesso")
                    # Alternar seq_num
                    self.seq_num = 1 - self.seq_num
                    self.state = f'WAIT_CALL_{self.seq_num}'
                    return True

                # NAK ou ACK com seq_num incorreto
                elif response.packet_type == PacketType.NAK or \
                        (response.packet_type == PacketType.ACK and response.seq_num != self.seq_num):
                    logger.warning(f"NAK ou ACK({response.seq_num}) incorreto - Retransmitindo")
                    self.retransmissions += 1
                    self._send_packet(self.current_packet)

            except socket.timeout:
                logger.error("Timeout")
                return False

        return True

    def _send_packet(self, packet):
        raw_data = packet.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, self.dest_addr)
        else:
            self.socket.sendto(raw_data, self.dest_addr)

        self.packets_sent += 1
        packet_logger.log_send(packet, self.dest_addr)

    def get_statistics(self):
        return {
            'packets_sent': self.packets_sent,
            'retransmissions': self.retransmissions,
            'ack_corrupted': self.ack_corrupted,
            'retransmission_rate': self.retransmissions / self.packets_sent if self.packets_sent > 0 else 0
        }

    def close(self):
        self.socket.close()


class RDT21Receiver:
    """Receptor RDT 2.1 com verificação de número de sequência"""

    def __init__(self, port, channel=None):
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(('localhost', port))

        self.channel = channel
        self.running = False
        self.receive_thread = None

        # Estado - esperando seq_num específico
        self.expected_seq_num = 0
        self.received_messages = []

        # Estatísticas
        self.packets_received = 0
        self.corrupted_packets = 0
        self.duplicate_packets = 0

        logger.info(f"RDT 2.1 Receiver na porta {port}")

    def start(self):
        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.receive_thread.start()
        logger.info("Receiver iniciado")

    def _receive_loop(self):
        last_ack_addr = None

        while self.running:
            try:
                data, addr = self.socket.recvfrom(4096)
                self.packets_received += 1

                try:
                    packet = RDTPacket.deserialize(data)
                except (ValueError, struct.error) as e:
                    # Pacote inválido - enviar NAK
                    logger.warning(f"Erro ao deserializar pacote: {e}")
                    self._send_response(PacketType.NAK, self.expected_seq_num, addr)
                    continue

                packet_logger.log_receive(packet, addr)

                # Verificar corrupção
                if packet.is_corrupt():
                    self.corrupted_packets += 1
                    packet_logger.log_corruption(packet)
                    # Enviar NAK
                    self._send_response(PacketType.NAK, self.expected_seq_num, addr)
                    continue

                if packet.packet_type == PacketType.DATA:
                    # Verificar número de sequência
                    if packet.seq_num == self.expected_seq_num:
                        # Pacote esperado - entregar à aplicação
                        message = packet.data.decode('utf-8')
                        self.received_messages.append(message)
                        logger.info(f"✓ Mensagem {self.expected_seq_num} recebida: '{message}'")

                        # Enviar ACK com seq_num correto
                        self._send_response(PacketType.ACK, self.expected_seq_num, addr)
                        last_ack_addr = addr

                        # Alternar expected_seq_num
                        self.expected_seq_num = 1 - self.expected_seq_num
                    else:
                        # Pacote duplicado (seq_num incorreto)
                        self.duplicate_packets += 1
                        logger.warning(f"Pacote duplicado recebido: seq={packet.seq_num}, "
                                       f"esperado={self.expected_seq_num}")

                        # Reenviar ACK do pacote anterior
                        prev_seq = 1 - self.expected_seq_num
                        self._send_response(PacketType.ACK, prev_seq, addr)

            except Exception as e:
                if self.running:
                    logger.error(f"Erro: {e}")

    def _send_response(self, response_type, seq_num, dest_addr):
        """Envia ACK ou NAK com número de sequência"""
        response = RDTPacket(response_type, seq_num=seq_num, data=b'')
        raw_data = response.serialize()

        if self.channel:
            self.channel.send(raw_data, self.socket, dest_addr)
        else:
            self.socket.sendto(raw_data, dest_addr)

        response_name = 'ACK' if response_type == PacketType.ACK else 'NAK'
        logger.debug(f"Enviado {response_name}({seq_num}) para {dest_addr}")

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


# Exemplo de uso e teste
if __name__ == "__main__":
    from utils.simulator import UnreliableChannel
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == 'receiver':
        # Canal com corrupção também no receptor
        channel = UnreliableChannel(loss_rate=0.0, corrupt_rate=0.2)
        receiver = RDT21Receiver(5001, channel=channel)
        receiver.start()

        print("Receptor RDT 2.1 aguardando mensagens...")
        print("Pressione Ctrl+C para encerrar\n")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nEncerrando...")
            receiver.close()
            channel.print_statistics()

            stats = receiver.get_statistics()
            print(f"\nEstatísticas do Receptor:")
            print(f"  Pacotes recebidos: {stats['packets_received']}")
            print(f"  Corrompidos: {stats['corrupted_packets']}")
            print(f"  Duplicados: {stats['duplicate_packets']}")
            print(f"  Mensagens: {stats['messages_delivered']}")
            print(f"\nMensagens: {receiver.get_messages()}")

    else:
        # 20% corrupção em DATA e ACKs
        channel = UnreliableChannel(loss_rate=0.0, corrupt_rate=0.2)

        sender = RDT21Sender(5000, channel=channel)
        sender.set_destination('localhost', 5001)

        print("Remetente RDT 2.1 - 10 mensagens com 20% corrupção\n")

        messages = [f"Mensagem {i + 1}" for i in range(10)]

        for msg in messages:
            print(f"Enviando: {msg}")
            success = sender.send(msg)
            print(f"  {'✓' if success else '✗'} {msg}\n")
            time.sleep(0.3)

        sender.close()
        channel.print_statistics()

        stats = sender.get_statistics()
        print(f"\nEstatísticas:")
        print(f"  Pacotes enviados: {stats['packets_sent']}")
        print(f"  Retransmissões: {stats['retransmissions']}")
        print(f"  ACKs corrompidos: {stats['ack_corrupted']}")
        print(f"  Taxa retransmissão: {stats['retransmission_rate']:.2%}")

        # Overhead calculation
        overhead = 6  # Type(1) + SeqNum(1) + Checksum(4)
        print(f"\nOverhead: {overhead} bytes por pacote")