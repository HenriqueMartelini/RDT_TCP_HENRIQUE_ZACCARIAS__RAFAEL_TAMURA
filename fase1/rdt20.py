"""
RDT 2.0 - Transferência confiável com detecção de erros
Características: ACK/NAK, checksum, sem números de sequência
"""

import socket
import struct
import hashlib
import logging
import random
import threading

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('rdt20')

# Contador global de pacotes
packet_counter = 0

# --- CLASSE RDTPacket CORRIGIDA ---

class RDTPacket:
    """Pacote RDT 2.0 com checksum"""
    TYPE_DATA = 0
    TYPE_ACK = 1
    TYPE_NAK = 2

    # Header: type(1), seq(1), len(2) = 4 bytes
    # Checksum: 16 bytes (MD5)
    # Total non-payload: 20 bytes
    HEADER_FMT = '!BBH'
    HEADER_LEN = struct.calcsize(HEADER_FMT)
    CHECKSUM_LEN = 16

    def __init__(self, pkt_type, seq_num, data=b''):
        self.type = pkt_type
        self.seq_num = seq_num
        self.data = data
        self.checksum = None # Será definido no to_bytes ou from_bytes

    def _calculate_checksum(self):
        """Calcula checksum MD5 sobre o header (sem checksum) e os dados"""
        # O checksum DEVE cobrir o header (type, seq, len) e os dados
        header = struct.pack(self.HEADER_FMT, self.type, self.seq_num, len(self.data))
        content = header + self.data
        return hashlib.md5(content).digest()

    def to_bytes(self):
        """Serializa pacote, calculando o checksum no momento"""
        self.checksum = self._calculate_checksum()
        header = struct.pack(self.HEADER_FMT, self.type, self.seq_num, len(self.data))
        return header + self.checksum + self.data

    @staticmethod
    def from_bytes(data):
        """Deserializa pacote a partir de bytes"""
        min_len = RDTPacket.HEADER_LEN + RDTPacket.CHECKSUM_LEN
        if len(data) < min_len:
            raise ValueError(f"Pacote muito curto. Mínimo: {min_len}, Recebido: {len(data)}")

        # Desempacota header
        pkt_type, seq_num, data_len = struct.unpack(RDTPacket.HEADER_FMT, data[:RDTPacket.HEADER_LEN])

        # Extrai checksum
        checksum_start = RDTPacket.HEADER_LEN
        checksum_end = checksum_start + RDTPacket.CHECKSUM_LEN
        checksum = data[checksum_start:checksum_end]

        # Extrai dados
        data_start = checksum_end
        data_end = data_start + data_len

        # Verificação de pacote truncado
        if len(data) < data_end:
             raise ValueError(f"Pacote truncado. Esperava {data_len} bytes de dados (total {data_end}), mas pacote só tem {len(data)} bytes.")

        payload = data[data_start:data_end]

        packet = RDTPacket(pkt_type, seq_num, payload)
        packet.checksum = checksum # Armazena o checksum recebido
        return packet

    def verify_checksum(self):
        """Verifica integridade do pacote comparando o checksum recebido com um novo cálculo"""
        if self.checksum is None:
            return False # Pacote não foi recebido, foi criado localmente

        expected_checksum = self._calculate_checksum()
        return self.checksum == expected_checksum

    def __repr__(self):
        type_name = {0: 'DATA', 1: 'ACK', 2: 'NAK'}.get(self.type, 'UNKNOWN')
        return f"RDTPacket(type={type_name}, seq={self.seq_num}, len={len(self.data)})"

# --- FIM DA CLASSE CORRIGIDA ---


class RDT20Sender:
    """Sender RDT 2.0"""

    def __init__(self, local_port, channel=None):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('', local_port))
        self.sock.settimeout(2.0)
        self.dest = None
        self.corruption_rate = 0.0
        self.channel = channel
        self.packets_sent = 0
        self.retransmissions = 0
        logger.info(f"RDT 2.0 Sender inicializado na porta {local_port}")

    def set_destination(self, host, port):
        """Define destino"""
        self.dest = (host, port)
        logger.info(f"Destino configurado: {self.dest}")

    def set_corruption_rate(self, rate):
        """Define taxa de corrupção para simulação"""
        self.corruption_rate = rate

    def _corrupt_packet(self, packet_bytes):
        """Simula corrupção de pacote"""
        if random.random() < self.corruption_rate:
            # Corrompe um byte aleatório
            data = bytearray(packet_bytes)
            pos = random.randint(0, len(data) - 1)
            data[pos] = (data[pos] + 1) % 256
            logger.warning(f"[SIMULADOR] Corrompendo pacote no byte {pos}")
            return bytes(data)
        return packet_bytes

    def send(self, data):
        """Envia dados com protocolo RDT 2.0"""
        global packet_counter

        if not self.dest:
            raise RuntimeError("Destino não configurado")

        while True:
            # Cria e envia pacote DATA
            packet = RDTPacket(RDTPacket.TYPE_DATA, 0, data.encode() if isinstance(data, str) else data)
            packet_bytes = packet.to_bytes()

            # Simula corrupção
            packet_bytes = self._corrupt_packet(packet_bytes)

            packet_counter += 1
            logger.info(f"[SEND #{packet_counter}] → {self.dest}: {packet}")
            self.packets_sent += 1
            if self.channel:
                self.channel.send(packet_bytes, self.sock, self.dest)
            else:
                self.sock.sendto(packet_bytes, self.dest)

            # Aguarda ACK/NAK
            try:
                response, addr = self.sock.recvfrom(1024)
                packet_counter += 1

                ack_packet = RDTPacket.from_bytes(response)
                logger.info(f"[RECV] ← {addr}: {ack_packet}")

                # Verifica checksum do ACK/NAK
                if not ack_packet.verify_checksum():
                    logger.warning("ACK/NAK corrompido - Retransmitindo")
                    self.retransmissions += 1
                    continue

                if ack_packet.type == RDTPacket.TYPE_ACK:
                    logger.info("ACK recebido - Transmissão bem-sucedida")
                    return True
                elif ack_packet.type == RDTPacket.TYPE_NAK:
                    logger.warning("NAK recebido - Retransmitindo")
                    self.retransmissions += 1
                    continue

            except socket.timeout:
                logger.warning("Timeout - Retransmitindo")
                self.retransmissions += 1
                continue
            except Exception as e:
                # Captura outros erros de desserialização (ex: pacote truncado)
                logger.error(f"Erro ao processar resposta: {e} - Retransmitindo")
                self.retransmissions += 1
                continue

    def get_statistics(self):
        """Retorna estatísticas"""
        return {
            'packets_sent': self.packets_sent,
            'retransmissions': self.retransmissions,
            'retransmission_rate': self.retransmissions / self.packets_sent if self.packets_sent > 0 else 0
        }

    def close(self):
        """Fecha socket"""
        self.sock.close()
        logger.info("Sender fechado")


class RDT20Receiver:
    """Receiver RDT 2.0"""

    def __init__(self, local_port, channel=None):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('', local_port))
        self.running = False
        self.channel = channel
        self.received_messages = []
        self.received_set = set()  # Para evitar duplicatas
        self.packets_received = 0
        self.corrupted_packets = 0
        logger.info(f"RDT 2.0 Receiver inicializado na porta {local_port}")

    def start(self):
        """Inicia receiver em thread"""
        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.receive_thread.start()
        logger.info("Receiver iniciado")

    def _receive_loop(self):
        """Loop de recepção em thread"""
        while self.running:
            try:
                # Verifica se o socket ainda está válido
                try:
                    if self.sock.fileno() == -1:
                        break
                except (OSError, ValueError):
                    # Socket já foi fechado
                    break
                
                self.receive(timeout=1.0)
            except OSError as e:
                # Socket fechado ou erro de I/O
                if e.errno == 9:  # Bad file descriptor
                    break
                if not self.running:
                    break
                # Outros erros de I/O - apenas log se ainda está rodando
                if self.running:
                    logger.debug(f"Erro de I/O no loop de recepção: {e}")
            except socket.timeout:
                # Timeout é normal, continua
                continue
            except Exception as e:
                if self.running:
                    logger.debug(f"Erro no loop de recepção: {e}")
                else:
                    break

    def receive(self, timeout=None):
        """Recebe dados"""
        global packet_counter

        # Verifica se o socket ainda está válido
        try:
            if self.sock.fileno() == -1:
                return None
        except (OSError, ValueError):
            # Socket já foi fechado
            return None

        try:
            if timeout:
                self.sock.settimeout(timeout)
            else:
                self.sock.settimeout(None)
        except OSError:
            # Socket foi fechado durante a configuração
            return None

        try:
            data, addr = self.sock.recvfrom(2048)
            packet_counter += 1
            self.packets_received += 1

            # Deserializa pacote
            packet = RDTPacket.from_bytes(data)
            logger.info(f"[RECV] ← {addr}: {packet}")

            # Verifica checksum
            if not packet.verify_checksum():
                logger.error(f"[CORRUPT] Pacote corrompido: {packet}")
                self.corrupted_packets += 1
                # Envia NAK
                nak = RDTPacket(RDTPacket.TYPE_NAK, 0)
                packet_counter += 1
                logger.info(f"[SEND #{packet_counter}] → {addr}: {nak}")
                nak_bytes = nak.to_bytes()
                if self.channel:
                    self.channel.send(nak_bytes, self.sock, addr)
                else:
                    self.sock.sendto(nak_bytes, addr)
                return None

            # Pacote OK - processa dados
            if packet.type == RDTPacket.TYPE_DATA:
                message = packet.data.decode('utf-8', errors='ignore')
                # Evitar duplicatas (RDT 2.0 não tem números de sequência)
                if message not in self.received_set:
                    logger.info(f"Mensagem recebida: '{message}'")
                    self.received_messages.append(message)
                    self.received_set.add(message)
                else:
                    logger.debug(f"Mensagem duplicada ignorada: '{message}'")

                # Envia ACK
                ack = RDTPacket(RDTPacket.TYPE_ACK, 0)
                packet_counter += 1
                logger.info(f"[SEND #{packet_counter}] → {addr}: {ack}")
                ack_bytes = ack.to_bytes()
                if self.channel:
                    self.channel.send(ack_bytes, self.sock, addr)
                else:
                    self.sock.sendto(ack_bytes, addr)

                return message

            return None # Ignora pacotes que não são DATA

        except socket.timeout:
            return None
        except OSError as e:
            # Socket fechado ou erro de I/O
            if e.errno == 9:  # Bad file descriptor
                return None
            raise  # Re-raise outros erros de I/O
        except Exception as e:
            # Captura erros de desserialização (ex: pacote curto ou truncado)
            logger.error(f"Erro ao desserializar pacote: {e}")
            return None

    def stop(self):
        """Para receiver"""
        self.running = False
        if hasattr(self, 'receive_thread') and self.receive_thread.is_alive():
            self.receive_thread.join(timeout=2.0)
        logger.info("Receiver parado")

    def get_messages(self):
        """Retorna lista de mensagens recebidas"""
        return self.received_messages.copy()

    def get_statistics(self):
        """Retorna estatísticas"""
        return {
            'packets_received': self.packets_received,
            'corrupted_packets': self.corrupted_packets,
            'messages_delivered': len(self.received_messages)
        }

    def close(self):
        """Fecha socket"""
        # Para o loop de recepção antes de fechar o socket
        self.stop()
        try:
            if self.sock.fileno() != -1:
                self.sock.close()
        except (OSError, ValueError):
            # Socket já foi fechado ou inválido
            pass
        logger.info("Receiver fechado")


# Exemplo de uso
if __name__ == "__main__":
    import threading
    import time

    def receiver_thread():
        receiver = RDT20Receiver(5001)
        receiver.start()

        for _ in range(5):
            msg = receiver.receive(timeout=5.0)
            if msg:
                print(f"✓ Recebido: {msg}")

        receiver.stop()
        receiver.close()

    # Inicia receiver em thread separada
    r_thread = threading.Thread(target=receiver_thread)
    r_thread.start()

    time.sleep(1)  # Aguarda receiver iniciar

    # Sender
    sender = RDT20Sender(5000)
    sender.set_destination('localhost', 5001)
    sender.set_corruption_rate(0.3)  # 30% de corrupção

    for i in range(5):
        print(f"\n=== Enviando mensagem {i} ===")
        sender.send(f"Teste {i}")
        time.sleep(0.5)

    sender.close()
    r_thread.join()