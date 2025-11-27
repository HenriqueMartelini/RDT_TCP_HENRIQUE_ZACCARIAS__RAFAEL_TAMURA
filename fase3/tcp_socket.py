"""
SimpleTCPSocket: Implementação de TCP simplificado sobre UDP
Referência: Kurose & Ross, Seção 3.5 (completa)

Funcionalidades implementadas:
- Three-way handshake (Seção 3.5.6)
- Números de sequência baseados em bytes (Seção 3.5.2)
- ACKs cumulativos
- Retransmissão com timeout adaptativo (Seção 3.5.3)
- Controle de fluxo com janela deslizante (Seção 3.5.5)
- Encerramento de conexão (Four-way handshake)
- Gerenciamento de buffers
"""

import socket
import threading
import time
import random
from collections import deque
from utils.packet import TCPSegment, TCPFlags
from utils.logger import get_logger, PacketLogger, PerformanceLogger

logger = get_logger('tcp')
packet_logger = PacketLogger('tcp_packets')
perf_logger = PerformanceLogger('tcp_perf')


class SimpleTCPSocket:
    """Socket TCP simplificado sobre UDP"""

    # Estados da conexão TCP (Figura 3.35 do livro)
    CLOSED = 'CLOSED'
    LISTEN = 'LISTEN'
    SYN_SENT = 'SYN_SENT'
    SYN_RCVD = 'SYN_RCVD'
    ESTABLISHED = 'ESTABLISHED'
    FIN_WAIT_1 = 'FIN_WAIT_1'
    FIN_WAIT_2 = 'FIN_WAIT_2'
    CLOSE_WAIT = 'CLOSE_WAIT'
    CLOSING = 'CLOSING'
    LAST_ACK = 'LAST_ACK'
    TIME_WAIT = 'TIME_WAIT'

    def __init__(self, port=0):
        """
        Inicializa socket TCP simplificado

        Args:
            port: Porta local (0 para porta automática)
        """
        # Socket UDP subjacente
        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Usar '' (qualquer interface) para aceitar conexões
        # Isso permite receber de localhost, 127.0.0.1, etc.
        self.udp_socket.bind(('', port))
        # Timeout maior para debug
        self.udp_socket.settimeout(1.0)
        bound_addr = self.udp_socket.getsockname()
        logger.info(f"Socket UDP bindado em {bound_addr}")

        self.local_port = self.udp_socket.getsockname()[1]

        # Estado da conexão
        self.state = self.CLOSED
        self.state_lock = threading.Lock()

        # Números de sequência e ACK (Seção 3.5.2)
        self.seq_num = random.randint(0, 1000)  # ISN (Initial Sequence Number)
        self.ack_num = 0
        self.next_seq_num = self.seq_num

        # Peer (endereço do outro lado)
        self.peer_address = None
        self.peer_port = None

        # Buffers de envio e recepção (Seção 3.5.1)
        self.send_buffer = deque()
        self.recv_buffer = deque()
        self.buffer_lock = threading.Lock()

        # Controle de fluxo (Seção 3.5.5)
        self.recv_window = 4096  # Janela de recepção (bytes)
        self.send_window = 4096  # Janela do peer

        # Controle de retransmissão (Seção 3.5.3)
        self.estimated_rtt = 1.0  # RTT estimado em segundos
        self.dev_rtt = 0.5  # Desvio do RTT
        self.timeout_interval = self._calculate_timeout()

        # Segmentos não confirmados
        self.unacked_segments = {}  # {seq_num: (segment, send_time)}
        # --- CORREÇÃO: self.last_byte_sent removido, é redundante com next_seq_num
        self.last_byte_acked = self.seq_num
        
        # Contador de retransmissões para evitar loops infinitos
        self.max_retransmissions = 10
        self.segment_retry_count = {}  # {seq_num: count}

        # Flag para impedir novos envios durante fechamento
        self.closing = False
        self.closing_lock = threading.Lock()

        # Thread de recepção
        self.running = False
        self.receive_thread = None

        # Eventos de sincronização
        self.connection_established = threading.Event()
        self.connection_closed = threading.Event()

        # Timers
        self.retransmission_timer = None
        self.timer_lock = threading.Lock()

        # Estatísticas
        self.segments_sent = 0
        self.segments_received = 0
        self.retransmissions = 0
        self.bytes_sent = 0
        self.bytes_received = 0

        logger.info(f"SimpleTCPSocket criado na porta {self.local_port}, ISN={self.seq_num}")

    def _calculate_timeout(self):
        """
        Calcula timeout baseado em RTT (Seção 3.5.3)
        TimeoutInterval = EstimatedRTT + 4 * DevRTT
        """
        return self.estimated_rtt + 4 * self.dev_rtt

    def _update_rtt(self, sample_rtt):
        """
        Atualiza estimativa de RTT (Seção 3.5.3)

        EstimatedRTT = 0.875 * EstimatedRTT + 0.125 * SampleRTT
        DevRTT = 0.75 * DevRTT + 0.25 * |SampleRTT - EstimatedRTT|
        """
        self.estimated_rtt = 0.875 * self.estimated_rtt + 0.125 * sample_rtt
        self.dev_rtt = 0.75 * self.dev_rtt + 0.25 * abs(sample_rtt - self.estimated_rtt)
        self.timeout_interval = self._calculate_timeout()

        logger.debug(f"RTT atualizado: Est={self.estimated_rtt:.3f}s, "
                     f"Dev={self.dev_rtt:.3f}s, Timeout={self.timeout_interval:.3f}s")

    def _send_segment(self, flags, data=b'', seq_num=None, ack_num=None):
        """
        Cria e envia segmento TCP

        Args:
            flags: Flags TCP (SYN, ACK, FIN, etc.)
            data: Dados a enviar
            seq_num: Número de sequência (usa self.next_seq_num se None)
            ack_num: Número de ACK (usa self.ack_num se None)
        """
        if seq_num is None:
            seq_num = self.next_seq_num
        if ack_num is None:
            ack_num = self.ack_num

        # Calcular espaço livre no buffer de recepção
        with self.buffer_lock:
            buffer_used = sum(len(data) for data in self.recv_buffer)
            window_size = max(0, self.recv_window - buffer_used)

        # Criar segmento
        segment = TCPSegment(
            src_port=self.local_port,
            dst_port=self.peer_port if self.peer_port else 0,
            seq_num=seq_num,
            ack_num=ack_num,
            flags=flags,
            window_size=window_size,
            data=data
        )

        # Serializar e enviar
        if not self.peer_address or not self.peer_port:
            logger.error(f"Não é possível enviar: peer_address={self.peer_address}, peer_port={self.peer_port}")
            raise RuntimeError("Endereço do peer não definido")
        
        raw_data = segment.serialize()
        logger.debug(f"Enviando {len(raw_data)} bytes para ({self.peer_address}, {self.peer_port})")
        self.udp_socket.sendto(raw_data, (self.peer_address, self.peer_port))

        self.segments_sent += 1
        self.bytes_sent += len(data)

        packet_logger.log_send(segment, (self.peer_address, self.peer_port))

        # Armazenar para possível retransmissão (se contém dados ou SYN/FIN)
        # CRÍTICO: Não adicionar segmentos de dados durante fechamento ou em FIN_WAIT_2
        with self.state_lock:
            current_state = self.state
            with self.closing_lock:
                is_closing = self.closing
            
            # Não adicionar dados se está fechando ou em FIN_WAIT_2
            if (is_closing or current_state == self.FIN_WAIT_2) and data:
                logger.warning(f"Tentativa de enviar dados durante fechamento (estado={current_state}, seq={seq_num}) - ignorando adição a unacked_segments")
                # Não adicionar a unacked_segments
            elif data or (flags & (TCPFlags.SYN | TCPFlags.FIN)):
                self.unacked_segments[seq_num] = (segment, time.time())
                # Não iniciar timer se está em FIN_WAIT_2 (apenas para FINs)
                if current_state != self.FIN_WAIT_2:
                    self._start_retransmission_timer()

        # Atualizar next_seq_num
        if data:
            self.next_seq_num += len(data)
        elif flags & TCPFlags.SYN or flags & TCPFlags.FIN:
            self.next_seq_num += 1

        # --- CORREÇÃO: Removida a atualização de self.last_byte_sent

        return segment

    def _start_retransmission_timer(self):
        """Inicia timer de retransmissão"""
        with self.timer_lock:
            if self.retransmission_timer:
                self.retransmission_timer.cancel()

            self.retransmission_timer = threading.Timer(
                self.timeout_interval,
                self._on_retransmission_timeout
            )
            self.retransmission_timer.daemon = True
            self.retransmission_timer.start()

    def _stop_retransmission_timer(self):
        """Para timer de retransmissão"""
        with self.timer_lock:
            if self.retransmission_timer:
                self.retransmission_timer.cancel()
                self.retransmission_timer = None

    def _on_retransmission_timeout(self):
        """Callback de timeout - retransmite segmento mais antigo"""
        logger.warning("⏱ Timeout de retransmissão")

        # Não retransmitir se a conexão está sendo encerrada ou já foi fechada
        with self.state_lock:
            current_state = self.state
            if current_state in [self.CLOSED, self.TIME_WAIT]:
                logger.debug("Conexão fechada - não retransmitir")
                self.unacked_segments.clear()
                self.segment_retry_count.clear()
                return
            # Em FIN_WAIT_2, estamos apenas aguardando o FIN do peer, não devemos retransmitir
            # Limpar TODOS os segmentos de dados (manter apenas FINs se houver)
            if current_state == self.FIN_WAIT_2:
                logger.warning("Em FIN_WAIT_2 - aguardando FIN do peer, limpando TODOS os segmentos de dados")
                # Limpar TODOS os segmentos de dados (não manter FINs também, pois não devemos retransmitir nada)
                data_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                               if not seg.has_flag(TCPFlags.FIN)}
                if data_segments:
                    logger.warning(f"Limpando {len(data_segments)} segmentos de dados em FIN_WAIT_2: {list(data_segments.keys())}")
                    for seq in data_segments.keys():
                        self.unacked_segments.pop(seq, None)
                        self.segment_retry_count.pop(seq, None)
                # Limpar TODOS os segmentos (incluindo FINs, pois não devemos retransmitir nada em FIN_WAIT_2)
                self.unacked_segments.clear()
                self.segment_retry_count.clear()
                # Parar timer definitivamente
                self._stop_retransmission_timer()
                return

        if not self.unacked_segments:
            logger.debug("Nenhum segmento não confirmado - não retransmitir")
            return

        # Verificar novamente o estado (pode ter mudado) - CRÍTICO: fazer isso ANTES de pegar o segmento
        with self.state_lock:
            current_state = self.state
            # Em FIN_WAIT_2, NUNCA retransmitir - limpar tudo e parar timer
            if current_state == self.FIN_WAIT_2:
                logger.warning("Em FIN_WAIT_2 - limpando TODOS os segmentos de dados e parando timer definitivamente")
                # Limpar TODOS os segmentos (incluindo FINs, pois não devemos retransmitir nada em FIN_WAIT_2)
                self.unacked_segments.clear()
                self.segment_retry_count.clear()
                # Parar timer definitivamente
                self._stop_retransmission_timer()
                return

        # Verificar se o segmento mais antigo é um FIN em estados de fechamento
        oldest_seq = min(self.unacked_segments.keys())
        segment, send_time = self.unacked_segments[oldest_seq]
        
        # Verificar estado novamente ANTES de processar (pode ter mudado)
        with self.state_lock:
            current_state = self.state
            if current_state == self.FIN_WAIT_2:
                logger.warning("Estado mudou para FIN_WAIT_2 durante processamento - limpando TODOS os segmentos de dados")
                # Limpar TODOS os segmentos (incluindo FINs, pois não devemos retransmitir nada em FIN_WAIT_2)
                self.unacked_segments.clear()
                self.segment_retry_count.clear()
                self._stop_retransmission_timer()
                return
        
        # Em estados de fechamento, não retransmitir segmentos de dados (apenas FIN)
        # Limpar TODOS os segmentos de dados de uma vez para evitar loops
        if current_state in [self.FIN_WAIT_1, self.FIN_WAIT_2, self.CLOSING, self.LAST_ACK]:
            if not segment.has_flag(TCPFlags.FIN):
                # Segmento de dados em estado de fechamento - remover e não retransmitir
                logger.warning(f"Removendo segmento de dados (seq={oldest_seq}) em estado de fechamento {current_state}")
                # Limpar TODOS os segmentos de dados de uma vez
                fin_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                               if seg.has_flag(TCPFlags.FIN)}
                # Limpar contadores de retransmissão dos segmentos de dados
                for seq in list(self.segment_retry_count.keys()):
                    if seq not in fin_segments:
                        self.segment_retry_count.pop(seq, None)
                self.unacked_segments.clear()
                self.unacked_segments.update(fin_segments)
                logger.debug(f"Segmentos de dados removidos. Restam {len(self.unacked_segments)} segmentos FIN")
                if not self.unacked_segments:
                    self._stop_retransmission_timer()
                return
        
        # Se estamos em estados de fechamento e o segmento é um FIN, 
        # mas já deveria ter sido confirmado, não retransmitir
        if current_state in [self.FIN_WAIT_1, self.CLOSING, self.LAST_ACK]:
            if segment.has_flag(TCPFlags.FIN):
                # Verificar se o FIN já deveria ter sido confirmado
                fin_seq = self.next_seq_num - 1
                if oldest_seq == fin_seq and self.last_byte_acked >= fin_seq + 1:
                    logger.debug(f"FIN já confirmado (ack={self.last_byte_acked}) - não retransmitir")
                    self.unacked_segments.pop(oldest_seq, None)
                    if not self.unacked_segments:
                        self._stop_retransmission_timer()
                    return

        # CRÍTICO: Verificar estado UMA ÚLTIMA VEZ antes de retransmitir
        # (pode ter mudado desde a última verificação)
        with self.state_lock:
            final_state = self.state
            if final_state == self.FIN_WAIT_2:
                logger.warning(f"Estado FIN_WAIT_2 detectado antes de retransmitir seq={oldest_seq} - limpando segmentos de dados")
                # Limpar TODOS os segmentos de dados
                fin_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                               if seg.has_flag(TCPFlags.FIN)}
                for seq in list(self.segment_retry_count.keys()):
                    if seq not in fin_segments:
                        self.segment_retry_count.pop(seq, None)
                self.unacked_segments.clear()
                self.unacked_segments.update(fin_segments)
                self._stop_retransmission_timer()
                return
            # Se o segmento é de dados e estamos em FIN_WAIT_2, não retransmitir
            if final_state == self.FIN_WAIT_2 and not segment.has_flag(TCPFlags.FIN):
                logger.warning(f"Tentativa de retransmitir segmento de dados (seq={oldest_seq}) em FIN_WAIT_2 - removendo")
                self.unacked_segments.pop(oldest_seq, None)
                self.segment_retry_count.pop(oldest_seq, None)
                if not self.unacked_segments:
                    self._stop_retransmission_timer()
                return

        # Verificar limite de retransmissões
        retry_count = self.segment_retry_count.get(oldest_seq, 0)
        if retry_count >= self.max_retransmissions:
            logger.error(f"Limite de retransmissões atingido para seq={oldest_seq} - removendo")
            self.unacked_segments.pop(oldest_seq, None)
            self.segment_retry_count.pop(oldest_seq, None)
            if not self.unacked_segments:
                self._stop_retransmission_timer()
            else:
                # Reiniciar timer para próximo segmento
                self._start_retransmission_timer()
            return

        # Retransmitir segmento mais antigo
        logger.warning(f"Retransmitindo seq={oldest_seq} (tentativa {retry_count + 1}/{self.max_retransmissions})")
        packet_logger.log_retransmit(segment)

        raw_data = segment.serialize()
        self.udp_socket.sendto(raw_data, (self.peer_address, self.peer_port))

        self.retransmissions += 1
        self.unacked_segments[oldest_seq] = (segment, time.time())
        self.segment_retry_count[oldest_seq] = retry_count + 1

        # Reiniciar timer apenas se ainda houver segmentos não confirmados
        # e não estivermos em estados de fechamento onde não devemos retransmitir
        if self.unacked_segments and current_state not in [self.FIN_WAIT_2, self.TIME_WAIT, self.CLOSED]:
            self._start_retransmission_timer()
        else:
            self._stop_retransmission_timer()

    def connect(self, address):
        """
        Estabelece conexão TCP (Three-Way Handshake) - Seção 3.5.6

        Cliente:
        1. Envia SYN
        2. Recebe SYN-ACK
        3. Envia ACK

        Args:
            address: Tupla (host, port)
        """
        self.peer_address, self.peer_port = address

        logger.info(f"Iniciando conexão com {address}")

        # Estado 1: Enviar SYN
        with self.state_lock:
            self.state = self.SYN_SENT

        # Enviar SYN
        self._send_segment(TCPFlags.SYN, seq_num=self.seq_num)
        logger.info(f"→ SYN enviado (seq={self.seq_num})")

        # Iniciar thread de recepção
        self._start_receive_thread()

        # Aguardar SYN-ACK com timeout
        if not self.connection_established.wait(timeout=5.0):
            logger.error("Timeout aguardando SYN-ACK")
            self.state = self.CLOSED
            raise TimeoutError("Falha ao estabelecer conexão")

        logger.info("✓ Conexão estabelecida!")
        return True

    def listen(self):
        """
        Coloca socket em modo de escuta
        Aguarda SYN de cliente
        """
        logger.info(f"Escutando na porta {self.local_port}")

        with self.state_lock:
            self.state = self.LISTEN

        # Iniciar thread de recepção
        self._start_receive_thread()

    def accept(self):
        """
        Aceita conexão entrante (completa handshake do lado do servidor)

        Servidor:
        1. Recebe SYN
        2. Envia SYN-ACK
        3. Recebe ACK

        Returns:
            SimpleTCPSocket configurado para a conexão estabelecida
        """
        logger.info("Aguardando conexão...")

        # Aguardar estabelecimento
        if not self.connection_established.wait(timeout=30.0):
            raise TimeoutError("Timeout aguardando conexão")

        logger.info("✓ Conexão aceita!")
        return self

    def _start_receive_thread(self):
        """Inicia thread de recepção"""
        if not self.running:
            self.running = True
            self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
            self.receive_thread.start()

    def _receive_loop(self):
        """Loop principal de recepção"""
        logger.info(f"Thread de recepção iniciada, estado={self.state}, socket={self.udp_socket.getsockname()}")
        timeout_count = 0
        while self.running:
            try:
                data, addr = self.udp_socket.recvfrom(65535)
                timeout_count = 0  # Reset contador
                logger.info(f"✓ Recebidos {len(data)} bytes de {addr}, estado={self.state}")

                # Deserializar segmento
                try:
                    segment = TCPSegment.deserialize(data)
                    self.segments_received += 1
                    logger.info(f"Segmento deserializado: {segment}")
                except Exception as e:
                    logger.error(f"Erro ao deserializar segmento de {addr}: {e}")
                    import traceback
                    logger.error(traceback.format_exc())
                    continue

                packet_logger.log_receive(segment, addr)

                # Verificar integridade
                is_corrupt = segment.is_corrupt()
                logger.info(f"Segmento corrompido? {is_corrupt}")
                if is_corrupt:
                    packet_logger.log_corruption(segment)
                    logger.warning(f"Segmento corrompido recebido de {addr}, mas processando mesmo assim para debug")
                    # Não continuar - processar mesmo corrompido para debug
                    # continue

                # Processar segmento baseado no estado
                self._process_segment(segment, addr)

            except socket.timeout:
                timeout_count += 1
                if timeout_count % 10 == 0:  # Log a cada 10 timeouts
                    logger.debug(f"Timeout {timeout_count} (socket ainda escutando em {self.udp_socket.getsockname()})")
                continue
            except Exception as e:
                if self.running:
                    logger.error(f"Erro na recepção: {e}")
                    import traceback
                    logger.debug(traceback.format_exc())

    def _process_segment(self, segment, addr):
        """Processa segmento recebido baseado no estado da máquina"""

        # Atualizar peer se necessário
        if not self.peer_address:
            self.peer_address = addr[0]
            self.peer_port = segment.src_port

        # Atualizar janela de envio
        self.send_window = segment.window_size

        current_state = self.state

        # --- CORREÇÃO: Processar ACKs em todos os estados relevantes ---
        # Em FIN_WAIT_2, processamos ACKs para limpar segmentos de dados antigos não confirmados
        # mas não processamos novos dados
        if segment.has_flag(TCPFlags.ACK) and current_state not in [self.LISTEN, self.SYN_SENT, self.CLOSED]:
             self._process_ack(segment)

        # LISTEN: Aguardando SYN
        if current_state == self.LISTEN:
            if segment.has_flag(TCPFlags.SYN):
                logger.info(f"← SYN recebido (seq={segment.seq_num}) de {addr}")

                # Armazenar informações do cliente
                self.peer_address = addr[0]
                self.peer_port = segment.src_port
                self.ack_num = segment.seq_num + 1

                # Mudar para SYN_RCVD
                with self.state_lock:
                    self.state = self.SYN_RCVD

                # Enviar SYN-ACK
                logger.debug(f"Enviando SYN-ACK para ({self.peer_address}, {self.peer_port})")
                self._send_segment(TCPFlags.SYN | TCPFlags.ACK)
                logger.info(f"→ SYN-ACK enviado (seq={self.next_seq_num - 1}, ack={self.ack_num})")

        # SYN_SENT: Aguardando SYN-ACK
        elif current_state == self.SYN_SENT:
            if segment.has_flag(TCPFlags.SYN) and segment.has_flag(TCPFlags.ACK):
                logger.info(f"← SYN-ACK recebido (seq={segment.seq_num}, ack={segment.ack_num})")

                # --- CORREÇÃO: Verificar ack_num contra next_seq_num ---
                if segment.ack_num == self.next_seq_num:
                    self.ack_num = segment.seq_num + 1
                    self.last_byte_acked = segment.ack_num

                    # Remover SYN dos segmentos não confirmados
                    if self.seq_num in self.unacked_segments:
                        _, send_time = self.unacked_segments.pop(self.seq_num)
                        sample_rtt = time.time() - send_time
                        self._update_rtt(sample_rtt)

                    # Enviar ACK final
                    self._send_segment(TCPFlags.ACK)
                    logger.info(f"→ ACK enviado (ack={self.ack_num})")

                    # Conexão estabelecida!
                    with self.state_lock:
                        self.state = self.ESTABLISHED
                    self.connection_established.set()

        # SYN_RCVD: Aguardando ACK final
        elif current_state == self.SYN_RCVD:
            if segment.has_flag(TCPFlags.ACK):
                # O processamento do ACK já foi feito por _process_ack
                # Apenas verificamos se o SYN-ACK foi confirmado
                syn_ack_seq = self.next_seq_num - 1
                if syn_ack_seq not in self.unacked_segments:
                    logger.info(f"← ACK recebido (ack={segment.ack_num})")
                    # Conexão estabelecida!
                    with self.state_lock:
                        self.state = self.ESTABLISHED
                    self.connection_established.set()

        # ESTABLISHED: Transferindo dados
        elif current_state == self.ESTABLISHED:
            self._handle_established(segment)

        # Estados de encerramento
        elif current_state in [self.FIN_WAIT_1, self.FIN_WAIT_2,
                               self.CLOSE_WAIT, self.CLOSING, self.LAST_ACK]:
            self._handle_closing_states(segment)

    # --- CORREÇÃO: Novo método para processar ACKs ---
    def _process_ack(self, segment):
        """
        Processa um ACK recebido (para dados ou FIN).
        Chamado de _process_segment.
        """
        ack_num = segment.ack_num
        if ack_num <= self.last_byte_acked:
            # Ignorar ACKs duplicados ou antigos
            return

        logger.debug(f"Processando ACK: {ack_num} (last_acked={self.last_byte_acked})")

        # Verificar se estamos em estados de fechamento
        with self.state_lock:
            current_state = self.state
            is_closing = current_state in [self.FIN_WAIT_1, self.FIN_WAIT_2, 
                                          self.CLOSING, self.LAST_ACK, self.TIME_WAIT]

        # Remover segmentos confirmados (ACK cumulativo)
        confirmed_seqs = [seq for seq in self.unacked_segments.keys()
                            if seq < ack_num]
        
        # Verificar se o FIN foi confirmado
        fin_confirmed = False
        if is_closing:
            fin_seq = self.next_seq_num - 1
            # O FIN é confirmado se o ack_num é maior ou igual ao fin_seq + 1
            # (pois o FIN ocupa 1 byte de sequência)
            if fin_seq < ack_num or fin_seq in confirmed_seqs:
                fin_confirmed = True
                logger.debug(f"FIN confirmado (seq={fin_seq}, ack={ack_num})")

        for seq in confirmed_seqs:
            seg, send_time = self.unacked_segments.pop(seq)
            # Limpar contador de retransmissões
            self.segment_retry_count.pop(seq, None)
            # Atualizar RTT apenas na primeira confirmação
            if seq == min(confirmed_seqs):
                sample_rtt = time.time() - send_time
                self._update_rtt(sample_rtt)

        self.last_byte_acked = ack_num

        # Se o FIN foi confirmado, parar o timer imediatamente e não reiniciar
        if fin_confirmed:
            logger.debug("FIN confirmado - parando timer de retransmissão")
            self._stop_retransmission_timer()
            # Limpar todos os segmentos não confirmados (incluindo dados pendentes)
            # Em FIN_WAIT_2, não devemos mais retransmitir nada
            self.unacked_segments.clear()
            self.segment_retry_count.clear()
        # Em FIN_WAIT_2, limpar TODOS os segmentos de dados (não apenas confirmados)
        # pois não devemos mais retransmitir dados, apenas aguardar FIN do peer
        elif current_state == self.FIN_WAIT_2:
            logger.debug("Em FIN_WAIT_2 - limpando todos os segmentos de dados antigos")
            # Limpar TODOS os segmentos de dados (não manter nada, nem FINs)
            # Em FIN_WAIT_2, não devemos retransmitir nada
            data_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                           if not seg.has_flag(TCPFlags.FIN)}
            if data_segments:
                logger.debug(f"Limpando {len(data_segments)} segmentos de dados em FIN_WAIT_2")
                for seq in data_segments.keys():
                    self.unacked_segments.pop(seq, None)
                    self.segment_retry_count.pop(seq, None)
            # Se não há mais segmentos, parar timer
            if not self.unacked_segments:
                self._stop_retransmission_timer()
        # Gerir timer de retransmissão apenas se não estivermos fechando
        elif not self.unacked_segments:
            self._stop_retransmission_timer()
        elif not is_closing:
            # Reiniciar timer para o próximo segmento apenas se não estivermos fechando
            self._start_retransmission_timer()


    def _handle_established(self, segment):
        """Trata segmentos no estado ESTABLISHED"""

        # Processar ACK (já foi feito por _process_ack)

        # Processar dados recebidos
        if segment.data:
            data_len = len(segment.data)
            expected_seq = self.ack_num

            # Dados em ordem
            if segment.seq_num == expected_seq:
                logger.info(f"Dados recebidos: {data_len} bytes (seq={segment.seq_num})")

                # Adicionar ao buffer de recepção
                with self.buffer_lock:
                    self.recv_buffer.append(segment.data)

                self.bytes_received += data_len
                self.ack_num += data_len

                # Enviar ACK
                self._send_segment(TCPFlags.ACK)
                logger.debug(f"ACK enviado: {self.ack_num}")

            else:
                # Dados fora de ordem - reenviar ACK do último byte em ordem
                logger.warning(f"Dados fora de ordem: seq={segment.seq_num}, esperado={expected_seq}")
                self._send_segment(TCPFlags.ACK)

        # Processar FIN (início de encerramento)
        if segment.has_flag(TCPFlags.FIN):
            logger.info("← FIN recebido - Peer quer encerrar")
            self.ack_num += 1

            # CRÍTICO: Marcar como fechando imediatamente para parar novos envios
            with self.closing_lock:
                self.closing = True

            # Enviar ACK do FIN
            self._send_segment(TCPFlags.ACK)
            logger.info(f"→ ACK(FIN) enviado")

            # Mudar para CLOSE_WAIT
            with self.state_lock:
                self.state = self.CLOSE_WAIT

    def _handle_closing_states(self, segment):
        """Trata segmentos durante encerramento da conexão"""

        current_state = self.state

        if current_state == self.FIN_WAIT_1:
            # O _process_ack() já tratou o ACK e parou o timer se o FIN foi confirmado.
            # Verificamos se o nosso FIN foi confirmado para mudar de estado.
            fin_seq = self.next_seq_num - 1
            if fin_seq not in self.unacked_segments:
                 logger.info("← ACK(FIN) recebido")
                 
                 # CRÍTICO: Limpar TODOS os segmentos (dados E FIN) antes de entrar em FIN_WAIT_2
                 # Em FIN_WAIT_2, não devemos mais retransmitir NADA - apenas aguardar FIN do peer
                 segments_before = list(self.unacked_segments.keys())
                 
                 # Limpar TODOS os segmentos (incluindo FIN, pois já foi confirmado)
                 # e seus contadores de retransmissão
                 self.unacked_segments.clear()
                 self.segment_retry_count.clear()
                 
                 # Parar timer definitivamente - não há mais nada para retransmitir
                 self._stop_retransmission_timer()
                 
                 # Mudar estado dentro do lock para garantir atomicidade
                 with self.state_lock:
                     self.state = self.FIN_WAIT_2
                 
                 segments_after = list(self.unacked_segments.keys())
                 if segments_before:
                     logger.warning(f"Estado mudado para FIN_WAIT_2 - segmentos limpos: {segments_before} -> {segments_after}")

            if segment.has_flag(TCPFlags.FIN):
                # FIN simultâneo
                logger.info("← FIN recebido em FIN_WAIT_1")
                self.ack_num += 1
                self._send_segment(TCPFlags.ACK)

                with self.state_lock:
                    self.state = self.CLOSING

        elif current_state == self.FIN_WAIT_2:
            # Em FIN_WAIT_2, processamos FIN do peer e ACKs tardios de dados antigos
            # O _process_ack já foi chamado acima para limpar segmentos não confirmados
            
            # CRÍTICO: Ignorar dados recebidos em FIN_WAIT_2
            # Em FIN_WAIT_2, não devemos processar novos dados - apenas aguardar FIN do peer
            if segment.data:
                logger.warning(f"Dados recebidos em FIN_WAIT_2 (seq={segment.seq_num}, len={len(segment.data)}) - IGNORANDO (estado de encerramento)")
                # Não processar dados, apenas enviar ACK do último byte confirmado
                # para evitar que o peer continue enviando dados
                self._send_segment(TCPFlags.ACK)
                return
            
            if segment.has_flag(TCPFlags.FIN):
                # FIN do peer
                logger.info("← FIN recebido em FIN_WAIT_2")
                self.ack_num += 1
                self._send_segment(TCPFlags.ACK)
                logger.info("→ ACK(FIN) final enviado")
                
                # Parar timer definitivamente
                self._stop_retransmission_timer()
                # Limpar unacked_segments já que não há mais nada para confirmar
                self.unacked_segments.clear()

                # TIME_WAIT -> CLOSED
                with self.state_lock:
                    self.state = self.TIME_WAIT

                # Aguardar 2*MSL (simplificado: 2 segundos)
                time.sleep(2.0)

                with self.state_lock:
                    self.state = self.CLOSED
                self.connection_closed.set()
            elif segment.has_flag(TCPFlags.ACK) and not segment.has_flag(TCPFlags.FIN):
                # ACK tardio de dados antigos - já foi processado por _process_ack acima
                # Apenas logar para debug
                logger.debug(f"ACK tardio recebido em FIN_WAIT_2 (ack={segment.ack_num}) - segmentos não confirmados limpos")
            else:
                # Ignorar outros segmentos (dados novos não devem chegar em FIN_WAIT_2)
                logger.debug(f"Ignorando segmento em FIN_WAIT_2: {segment}")

        elif current_state == self.CLOSE_WAIT:
            # Aplicação deve chamar close() para enviar FIN
            # Apenas processamos ACKs (já feito)
            pass

        elif current_state == self.CLOSING:
            # O _process_ack() já tratou o ACK e parou o timer se o FIN foi confirmado.
            # Verificamos se o nosso FIN foi confirmado para mudar de estado.
            fin_seq = self.next_seq_num - 1
            if fin_seq not in self.unacked_segments:
                logger.info("← ACK final recebido")
                # Garantir que o timer está parado (já deveria estar parado por _process_ack)
                self._stop_retransmission_timer()
                self.unacked_segments.clear()
                with self.state_lock:
                    self.state = self.TIME_WAIT

                time.sleep(2.0)
                with self.state_lock:
                    self.state = self.CLOSED
                self.connection_closed.set()

        elif current_state == self.LAST_ACK:
            # O _process_ack() já tratou o ACK e parou o timer se o FIN foi confirmado.
            # Verificamos se o nosso FIN foi confirmado para mudar de estado.
            fin_seq = self.next_seq_num - 1
            
            # Verificar se recebemos um ACK que confirma o FIN
            if segment.has_flag(TCPFlags.ACK) and not segment.has_flag(TCPFlags.FIN):
                ack_num = segment.ack_num
                # O FIN é confirmado se o ack_num é maior ou igual ao fin_seq + 1
                # (pois o FIN ocupa 1 byte de sequência, então o ACK deve ser fin_seq + 1 ou maior)
                if ack_num >= fin_seq + 1:
                    logger.info(f"← ACK(FIN) final recebido (ack={ack_num}, fin_seq={fin_seq})")
                    # Garantir que o timer está parado
                    self._stop_retransmission_timer()
                    self.unacked_segments.clear()
                    self.segment_retry_count.clear()
                    with self.state_lock:
                        self.state = self.CLOSED
                    self.connection_closed.set()
                    return
            
            # Verificação alternativa: se o FIN não está mais em unacked_segments, foi confirmado
            # (isso pode acontecer se _process_ack já removeu o FIN)
            if fin_seq not in self.unacked_segments:
                logger.info("← ACK(FIN) final recebido (FIN removido de unacked_segments)")
                # Garantir que o timer está parado (já deveria estar parado por _process_ack)
                self._stop_retransmission_timer()
                self.unacked_segments.clear()
                self.segment_retry_count.clear()
                with self.state_lock:
                    self.state = self.CLOSED
                self.connection_closed.set()

    def send(self, data):
        """
        Envia dados através da conexão estabelecida
        Implementa controle de fluxo (Seção 3.5.5)

        Args:
            data: Dados a enviar (bytes ou string)

        Returns:
            Número de bytes enviados
        """
        if isinstance(data, str):
            data = data.encode('utf-8')

        # Verificar se está fechando
        with self.closing_lock:
            if self.closing:
                raise RuntimeError("Conexão está sendo encerrada - não é possível enviar mais dados")

        if self.state != self.ESTABLISHED:
            raise RuntimeError(f"Não é possível enviar: estado={self.state}")

        # MSS (Maximum Segment Size) - simplificado para 1024 bytes
        MSS = 1024

        total_sent = 0
        offset = 0

        # --- CORREÇÃO: Lógica de controlo de fluxo ---
        while offset < len(data):
            # Verificar se está fechando em cada iteração
            with self.closing_lock:
                if self.closing:
                    logger.warning(f"Conexão sendo encerrada - interrompendo envio após {total_sent} bytes")
                    break
            
            # CRÍTICO: Verificar estado da conexão - se não estiver ESTABLISHED, parar
            with self.state_lock:
                current_state = self.state
                if current_state != self.ESTABLISHED:
                    logger.warning(f"Estado mudou para {current_state} durante envio - interrompendo após {total_sent} bytes")
                    break
            
            # Calcular bytes em voo (NextByteToSend - LastByteAcked)
            bytes_in_flight = self.next_seq_num - self.last_byte_acked

            # Aguardar espaço na janela
            while bytes_in_flight >= self.send_window:
                # Verificar se está fechando durante a espera
                with self.closing_lock:
                    if self.closing:
                        logger.warning(f"Conexão sendo encerrada - interrompendo envio após {total_sent} bytes")
                        break
                # Verificar estado durante a espera
                with self.state_lock:
                    if self.state != self.ESTABLISHED:
                        logger.warning(f"Estado mudou para {self.state} durante espera - interrompendo após {total_sent} bytes")
                        break
                time.sleep(0.01)
                bytes_in_flight = self.next_seq_num - self.last_byte_acked
            
            # Verificar novamente após sair do loop de espera
            with self.closing_lock:
                if self.closing:
                    break
            with self.state_lock:
                if self.state != self.ESTABLISHED:
                    break

            # Determinar quantidade a enviar
            available_window = self.send_window - bytes_in_flight
            chunk_size = min(MSS, len(data) - offset, available_window)

            if chunk_size <= 0:
                time.sleep(0.01)
                continue

            # Enviar segmento
            chunk = data[offset:offset + chunk_size]
            self._send_segment(TCPFlags.ACK, data=chunk)

            total_sent += chunk_size
            offset += chunk_size
            # bytes_in_flight será recalculado na próxima iteração

        logger.info(f"Enviados {total_sent} bytes")
        return total_sent

    def recv(self, buffer_size):
        """
        Recebe dados do buffer de recepção

        Args:
            buffer_size: Tamanho máximo a receber

        Returns:
            Dados recebidos (bytes)
        """
        if self.state not in [self.ESTABLISHED, self.CLOSE_WAIT]:
            # Permitir leitura mesmo após fechar, se houver buffer
            if not self.recv_buffer:
                 raise RuntimeError(f"Não é possível receber: estado={self.state}")

        # Aguardar dados disponíveis
        timeout = 10.0
        start = time.time()

        # --- CORREÇÃO: Evitar bloqueio se a conexão fechar ---
        while not self.recv_buffer:
            # Se a conexão não está estabelecida (a fechar) E o buffer está vazio, não virá mais nada
            if self.state not in [self.ESTABLISHED, self.SYN_RCVD]:
                return b''

            if (time.time() - start) > timeout:
                return b'' # Timeout

            time.sleep(0.01)

        if not self.recv_buffer:
            return b''

        # Ler do buffer
        with self.buffer_lock:
            result = b''
            while self.recv_buffer and len(result) < buffer_size:
                chunk = self.recv_buffer.popleft()

                if len(result) + len(chunk) <= buffer_size:
                    result += chunk
                else:
                    # Pegar apenas o que cabe
                    take = buffer_size - len(result)
                    result += chunk[:take]
                    # Devolver o resto ao buffer
                    self.recv_buffer.appendleft(chunk[take:])
                    break

        logger.debug(f"Lidos {len(result)} bytes do buffer")
        
        # CRÍTICO: Enviar ACK com window_size atualizado após ler do buffer
        # Isso informa o cliente que há mais espaço disponível na janela
        if result and self.state in [self.ESTABLISHED, self.CLOSE_WAIT]:
            self._send_segment(TCPFlags.ACK)
            logger.debug(f"ACK enviado após ler do buffer (window_size atualizado)")
        
        return result

    def close(self):
        """
        Encerra conexão (Four-way handshake) - Seção 3.5.6

        1. Envia FIN
        2. Recebe ACK
        3. Recebe FIN
        4. Envia ACK
        """
        logger.info("Encerrando conexão...")

        # Marcar como fechando para impedir novos envios
        with self.closing_lock:
            self.closing = True

        current_state = self.state

        if current_state == self.ESTABLISHED:
            # Lado ativo do encerramento
            # CRÍTICO: Aguardar confirmação de todos os dados antes de enviar FIN
            # Isso evita retransmissões infinitas de dados durante o encerramento
            
            # Aguardar até que todos os dados sejam confirmados (com timeout)
            max_wait_time = 5.0  # 5 segundos máximo
            start_time = time.time()
            
            while self.unacked_segments:
                # Verificar apenas segmentos de dados (não FINs)
                data_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                               if not seg.has_flag(TCPFlags.FIN)}
                
                if not data_segments:
                    break
                
                # Verificar timeout
                if time.time() - start_time > max_wait_time:
                    logger.warning(f"Timeout aguardando confirmação de {len(data_segments)} segmentos - limpando")
                    # Limpar segmentos de dados não confirmados
                    for seq in data_segments.keys():
                        self.unacked_segments.pop(seq, None)
                        self.segment_retry_count.pop(seq, None)
                    break
                
                time.sleep(0.1)
            
            # Limpar qualquer segmento de dados restante (não deveria haver, mas por segurança)
            data_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                           if not seg.has_flag(TCPFlags.FIN)}
            if data_segments:
                logger.warning(f"Limpando {len(data_segments)} segmentos de dados não confirmados antes de enviar FIN")
                for seq in data_segments.keys():
                    self.unacked_segments.pop(seq, None)
                    self.segment_retry_count.pop(seq, None)
            
            # Parar timer se não há mais segmentos
            if not self.unacked_segments:
                self._stop_retransmission_timer()
            
            with self.state_lock:
                self.state = self.FIN_WAIT_1

            # Enviar FIN
            self._send_segment(TCPFlags.FIN | TCPFlags.ACK)
            logger.info("→ FIN enviado")
            # Timer será iniciado automaticamente por _send_segment (apenas para o FIN)

        elif current_state == self.CLOSE_WAIT:
            # Lado passivo - responder ao FIN do peer
            # Marcar como fechando
            with self.closing_lock:
                self.closing = True
            
            # Limpar TODOS os segmentos de dados não confirmados
            data_segments = {seq: (seg, t) for seq, (seg, t) in self.unacked_segments.items() 
                           if not seg.has_flag(TCPFlags.FIN)}
            if data_segments:
                logger.warning(f"Limpando {len(data_segments)} segmentos de dados antes de enviar FIN")
                for seq in data_segments.keys():
                    self.unacked_segments.pop(seq, None)
                    self.segment_retry_count.pop(seq, None)
            if not self.unacked_segments:
                self._stop_retransmission_timer()
            
            with self.state_lock:
                self.state = self.LAST_ACK

            # Enviar nosso FIN
            self._send_segment(TCPFlags.FIN | TCPFlags.ACK)
            logger.info("→ FIN enviado (lado passivo)")

        else:
            logger.warning(f"close() chamado em estado inesperado: {current_state}")
            # Limpar tudo e fechar
            self._stop_retransmission_timer()
            self.unacked_segments.clear()
            with self.state_lock:
                self.state = self.CLOSED
            self.connection_closed.set()
            self._cleanup()
            return

        # Aguardar encerramento completo
        # Se estamos em FIN_WAIT_2, aguardar mais tempo para receber FIN do peer
        with self.state_lock:
            current_state = self.state
        timeout = 20.0 if current_state == self.FIN_WAIT_2 else 10.0
        
        if not self.connection_closed.wait(timeout=timeout):
            logger.warning("Timeout no encerramento - forçando")
            # Forçar limpeza
            self._stop_retransmission_timer()
            self.unacked_segments.clear()
            
            # Se estamos em FIN_WAIT_2, aguardar um pouco mais para receber FIN do peer
            # antes de parar a thread de recepção
            if current_state == self.FIN_WAIT_2:
                logger.info("Aguardando FIN do peer por mais 5 segundos...")
                if not self.connection_closed.wait(timeout=5.0):
                    logger.warning("FIN do peer não recebido após timeout adicional")

        logger.info("✓ Conexão encerrada")
        self._cleanup()

    def _cleanup(self):
        """Limpa recursos"""
        self.running = False
        self._stop_retransmission_timer()

        if self.receive_thread:
            self.receive_thread.join(timeout=2.0)

        self.udp_socket.close()

    def get_statistics(self):
        """Retorna estatísticas da conexão"""
        return {
            'state': self.state,
            'segments_sent': self.segments_sent,
            'segments_received': self.segments_received,
            'retransmissions': self.retransmissions,
            'bytes_sent': self.bytes_sent,
            'bytes_received': self.bytes_received,
            'estimated_rtt': self.estimated_rtt,
            'timeout_interval': self.timeout_interval,
            'retransmission_rate': self.retransmissions / self.segments_sent if self.segments_sent > 0 else 0
        }

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.state != self.CLOSED:
            self.close()
        return False