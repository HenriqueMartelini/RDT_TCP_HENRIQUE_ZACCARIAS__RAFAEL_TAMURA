"""
Sistema de Logging para Protocolos de Rede
"""

import logging
import sys
import time
from datetime import datetime
from collections import defaultdict


def get_logger(name):
    """
    Cria e retorna um logger configurado.
    
    Args:
        name: Nome do logger
        
    Returns:
        Logger configurado
    """
    logger = logging.getLogger(name)
    
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        
        # Handler para console
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(logging.INFO)
        
        # Formato
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%H:%M:%S'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    
    return logger


class PacketLogger:
    """
    Logger especializado para pacotes de rede.
    """
    
    def __init__(self, name):
        self.logger = get_logger(name)
        self.packet_count = 0
    
    def log_send(self, packet, dest):
        """Registra envio de pacote."""
        self.packet_count += 1
        self.logger.info(f"[SEND] → {dest}: {packet}")
    
    def log_receive(self, packet, source):
        """Registra recebimento de pacote."""
        self.logger.info(f"[RECV] ← {source}: {packet}")
    
    def log_retransmit(self, packet):
        """Registra retransmissão de pacote."""
        self.logger.warning(f"[RETX] Retransmitindo: {packet}")
    
    def log_timeout(self, seq_num):
        """Registra timeout."""
        self.logger.warning(f"[TIMEOUT] Seq={seq_num}")
    
    def log_ack(self, ack_num):
        """Registra recebimento de ACK."""
        self.logger.info(f"[ACK] ACK={ack_num}")
    
    def log_corruption(self, packet):
        """Registra corrupção de pacote."""
        self.logger.error(f"[CORRUPT] Pacote corrompido: {packet}")


class PerformanceLogger:
    """
    Logger para métricas de performance.
    """
    
    def __init__(self, name):
        self.logger = get_logger(name)
        self.measurements = {}
        self.start_times = {}
    
    def start_measurement(self, measurement_name):
        """
        Inicia uma medição de performance.
        
        Args:
            measurement_name: Nome da medição
        """
        self.start_times[measurement_name] = time.time()
        self.logger.info(f"[PERF] Iniciando medição: {measurement_name}")
    
    def end_measurement(self, measurement_name, bytes_transferred=0):
        """
        Finaliza uma medição de performance.
        
        Args:
            measurement_name: Nome da medição
            bytes_transferred: Bytes transferidos (opcional)
            
        Returns:
            Dicionário com métricas calculadas
        """
        if measurement_name not in self.start_times:
            self.logger.warning(f"[PERF] Medição '{measurement_name}' não foi iniciada")
            return {}
        
        elapsed = time.time() - self.start_times[measurement_name]
        
        metrics = {
            'elapsed_time': elapsed,
            'bytes_transferred': bytes_transferred
        }
        
        if bytes_transferred > 0 and elapsed > 0:
            metrics['throughput_mbps'] = (bytes_transferred * 8) / (elapsed * 1_000_000)
            metrics['throughput_kbps'] = (bytes_transferred * 8) / (elapsed * 1_000)
        else:
            metrics['throughput_mbps'] = 0.0
            metrics['throughput_kbps'] = 0.0
        
        self.measurements[measurement_name] = metrics
        
        self.logger.info(
            f"[PERF] {measurement_name}: "
            f"{elapsed:.3f}s, {bytes_transferred} bytes, "
            f"{metrics['throughput_mbps']:.3f} Mbps"
        )
        
        del self.start_times[measurement_name]
        
        return metrics
    
    def print_summary(self):
        """Imprime resumo de todas as medições."""
        if not self.measurements:
            return
        
        print("\n" + "=" * 70)
        print("RESUMO DE PERFORMANCE")
        print("=" * 70)
        
        for name, metrics in self.measurements.items():
            print(f"\n{name}:")
            print(f"  Tempo: {metrics['elapsed_time']:.3f}s")
            print(f"  Bytes: {metrics['bytes_transferred']:,}")
            print(f"  Throughput: {metrics['throughput_mbps']:.3f} Mbps")
        
        print("=" * 70)
