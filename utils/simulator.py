"""
Simulador de Canal Não Confiável
Simula perda, corrupção e delay de pacotes
"""

import random
import threading
import time


class UnreliableChannel:
    """
    Simula um canal de rede não confiável com perda, corrupção e delay.
    
    Args:
        loss_rate: Probabilidade de perda (0.0 a 1.0)
        corrupt_rate: Probabilidade de corrupção (0.0 a 1.0)
        delay_range: Tupla (min_delay, max_delay) em segundos
    """
    
    def __init__(self, loss_rate=0.0, corrupt_rate=0.0, delay_range=(0.0, 0.0)):
        self.loss_rate = loss_rate
        self.corrupt_rate = corrupt_rate
        self.delay_range = delay_range
        
        # Estatísticas
        self.packets_sent = 0
        self.packets_lost = 0
        self.packets_corrupted = 0
        self.packets_delivered = 0
    
    def send(self, packet, dest_socket, dest_addr):
        """
        Envia um pacote através do canal não confiável.
        
        Args:
            packet: Dados do pacote (bytes)
            dest_socket: Socket de destino
            dest_addr: Endereço de destino (host, port)
        """
        self.packets_sent += 1
        
        # Verificar perda
        if random.random() < self.loss_rate:
            self.packets_lost += 1
            return
        
        # Verificar corrupção
        if random.random() < self.corrupt_rate:
            packet = self._corrupt_packet(packet)
            self.packets_corrupted += 1
        
        # Calcular delay
        delay = random.uniform(*self.delay_range)
        
        # Enviar com delay
        def delayed_send():
            try:
                dest_socket.sendto(packet, dest_addr)
                self.packets_delivered += 1
            except:
                pass
        
        if delay > 0:
            timer = threading.Timer(delay, delayed_send)
            timer.daemon = True
            timer.start()
        else:
            delayed_send()
    
    def _corrupt_packet(self, packet):
        """
        Corrompe um pacote alterando alguns bytes aleatoriamente.
        
        Args:
            packet: Pacote original (bytes)
            
        Returns:
            Pacote corrompido (bytes)
        """
        if not packet:
            return packet
        
        packet_list = bytearray(packet)
        
        # Corromper 1-3 bytes aleatoriamente
        num_corruptions = random.randint(1, min(3, len(packet_list)))
        
        for _ in range(num_corruptions):
            idx = random.randint(0, len(packet_list) - 1)
            packet_list[idx] = (packet_list[idx] + random.randint(1, 255)) % 256
        
        return bytes(packet_list)
    
    def get_statistics(self):
        """
        Retorna estatísticas do canal.
        
        Returns:
            Dicionário com estatísticas
        """
        return {
            'packets_sent': self.packets_sent,
            'packets_lost': self.packets_lost,
            'packets_corrupted': self.packets_corrupted,
            'packets_delivered': self.packets_delivered
        }
    
    def print_statistics(self):
        """Imprime estatísticas do canal."""
        print("\n" + "=" * 50)
        print("ESTATÍSTICAS DO CANAL")
        print("=" * 50)
        print(f"Pacotes enviados:     {self.packets_sent}")
        print(f"Pacotes perdidos:      {self.packets_lost}")
        print(f"Pacotes corrompidos:   {self.packets_corrupted}")
        print(f"Pacotes entregues:     {self.packets_delivered}")
        
        if self.packets_sent > 0:
            loss_rate = (self.packets_lost / self.packets_sent) * 100
            corrupt_rate = (self.packets_corrupted / self.packets_sent) * 100
            delivery_rate = (self.packets_delivered / self.packets_sent) * 100
            print(f"\nTaxa de perda:        {loss_rate:.2f}%")
            print(f"Taxa de corrupção:    {corrupt_rate:.2f}%")
            print(f"Taxa de entrega:      {delivery_rate:.2f}%")
        
        print("=" * 50)
