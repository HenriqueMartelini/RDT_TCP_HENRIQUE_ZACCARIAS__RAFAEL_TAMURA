"""
Estruturas de pacotes para protocolos RDT e TCP.
"""

import struct
import hashlib
from enum import IntEnum

class PacketType(IntEnum):
    DATA = 0
    ACK = 1
    NAK = 2

class TCPFlags(IntEnum):
    FIN = 0x01
    SYN = 0x02
    RST = 0x04
    PSH = 0x08
    ACK = 0x10
    URG = 0x20

class RDTPacket:
    """Pacote para protocolos RDT 2.0, 2.1 e 3.0"""

    def __init__(self, packet_type, seq_num=0, data=b''):
        self.packet_type = packet_type
        self.seq_num = seq_num
        self.data = data
        self.checksum = self._calculate_checksum()

    def _calculate_checksum(self):
        content = struct.pack('!BB', self.packet_type, self.seq_num) + self.data
        return hashlib.md5(content).digest()[:4]

    def serialize(self):
        header = struct.pack('!BB4s', self.packet_type, self.seq_num, self.checksum)
        return header + self.data

    @staticmethod
    def deserialize(raw_data):
        if len(raw_data) < 6:
            raise ValueError("Pacote muito pequeno")

        packet_type, seq_num, checksum = struct.unpack('!BB4s', raw_data[:6])
        data = raw_data[6:]

        # Validar packet_type antes de criar o pacote
        try:
            PacketType(packet_type)
        except ValueError:
            # Tipo inválido (ex: 255 de pacote corrompido)
            # Criar pacote com tipo inválido, será detectado como corrompido
            pass

        packet = RDTPacket(packet_type, seq_num, data)
        packet.checksum = checksum
        return packet

    def is_corrupt(self):
        return self.checksum != self._calculate_checksum()

    def __repr__(self):
        try:
            type_name = PacketType(self.packet_type).name
        except ValueError:
            type_name = f"UNKNOWN({self.packet_type})"
        return f"RDTPacket(type={type_name}, seq={self.seq_num}, len={len(self.data)})"

class GBNPacket:
    """Pacote para Go-Back-N e Selective Repeat"""

    def __init__(self, packet_type, seq_num, data=b''):
        self.packet_type = packet_type
        self.seq_num = seq_num
        self.data = data
        self.checksum = self._calculate_checksum()

    def _calculate_checksum(self):
        content = struct.pack('!BI', self.packet_type, self.seq_num) + self.data
        return hashlib.md5(content).digest()[:4]

    def serialize(self):
        header = struct.pack('!BI4s', self.packet_type, self.seq_num, self.checksum)
        return header + self.data

    @staticmethod
    def deserialize(raw_data):
        if len(raw_data) < 9:
            raise ValueError("Pacote GBN muito pequeno")

        packet_type, seq_num, checksum = struct.unpack('!BI4s', raw_data[:9])
        data = raw_data[9:]

        packet = GBNPacket(packet_type, seq_num, data)
        packet.checksum = checksum
        return packet

    def is_corrupt(self):
        return self.checksum != self._calculate_checksum()

    def __repr__(self):
        return f"GBNPacket(seq={self.seq_num}, len={len(self.data)})"

class TCPSegment:
    """Segmento TCP simplificado"""

    def __init__(self, src_port, dst_port, seq_num, ack_num, flags, window_size, data=b''):
        self.src_port = src_port
        self.dst_port = dst_port
        self.seq_num = seq_num
        self.ack_num = ack_num
        self.flags = flags
        self.window_size = window_size
        self.data = data
        self.checksum = self._calculate_checksum()

    def _calculate_checksum(self):
        header = struct.pack('!HHIIBBH',
                            self.src_port, self.dst_port,
                            self.seq_num, self.ack_num,
                            20, self.flags, self.window_size)
        return hashlib.md5(header + self.data).digest()[:2]

    def serialize(self):
        # Converter checksum de bytes para inteiro
        checksum_int = int.from_bytes(self.checksum, byteorder='big') if isinstance(self.checksum, bytes) else self.checksum
        
        header = struct.pack('!HHIIBBHH2s',
                            self.src_port, self.dst_port,
                            self.seq_num, self.ack_num,
                            20, self.flags,
                            self.window_size, checksum_int,
                            b'\x00\x00')
        return header + self.data

    @staticmethod
    def deserialize(raw_data):
        if len(raw_data) < 20:
            raise ValueError("Segmento TCP muito pequeno")

        header = struct.unpack('!HHIIBBHH2s', raw_data[:20])
        src_port, dst_port, seq_num, ack_num, _, flags, window_size, checksum_int, _ = header
        data = raw_data[20:]

        # Converter checksum de inteiro para bytes
        checksum_bytes = checksum_int.to_bytes(2, byteorder='big')

        segment = TCPSegment(src_port, dst_port, seq_num, ack_num, flags, window_size, data)
        segment.checksum = checksum_bytes
        return segment

    def is_corrupt(self):
        calculated = self._calculate_checksum()
        # Comparar bytes diretamente
        if isinstance(self.checksum, bytes) and isinstance(calculated, bytes):
            return self.checksum != calculated
        # Se for inteiro, converter para bytes
        if isinstance(self.checksum, int):
            checksum_bytes = self.checksum.to_bytes(2, byteorder='big')
            return checksum_bytes != calculated
        return self.checksum != calculated

    def has_flag(self, flag):
        return bool(self.flags & flag)

    def __repr__(self):
        flags_str = []
        if self.has_flag(TCPFlags.SYN): flags_str.append('SYN')
        if self.has_flag(TCPFlags.ACK): flags_str.append('ACK')
        if self.has_flag(TCPFlags.FIN): flags_str.append('FIN')
        return f"TCPSegment(seq={self.seq_num}, ack={self.ack_num}, flags={','.join(flags_str)})"
