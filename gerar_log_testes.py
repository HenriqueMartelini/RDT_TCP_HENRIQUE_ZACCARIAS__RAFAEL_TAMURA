#!/usr/bin/env python3
"""
Script para gerar log completo dos testes
Executa todos os testes e salva o log em arquivo
"""

import sys
import os
import datetime
from io import StringIO

# Adiciona o diretório raiz ao path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def main():
    """Executa testes e gera log completo"""
    
    # Nome do arquivo de log com timestamp
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = f"log_testes_{timestamp}.txt"
    
    print(f"Executando testes e gerando log: {log_file}")
    print("=" * 80)
    
    # Capturar stdout e stderr
    old_stdout = sys.stdout
    old_stderr = sys.stderr
    
    log_output = StringIO()
    sys.stdout = TeeOutput(old_stdout, log_output)
    sys.stderr = TeeOutput(old_stderr, log_output)
    
    try:
        # Importar e executar testes
        from testes.test_completo import main as test_main
        
        print(f"\n{'=' * 80}")
        print(f"LOG DE TESTES - PROJETO REDES DE COMPUTADORES")
        print(f"Data/Hora: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"{'=' * 80}\n")
        
        success = test_main()
        
        print(f"\n{'=' * 80}")
        print(f"FIM DA EXECUÇÃO DOS TESTES")
        print(f"Status: {'SUCESSO' if success else 'FALHA'}")
        print(f"{'=' * 80}\n")
        
    except Exception as e:
        print(f"\nERRO FATAL: {e}")
        import traceback
        traceback.print_exc()
        success = False
    finally:
        # Restaurar stdout/stderr
        sys.stdout = old_stdout
        sys.stderr = old_stderr
        
        # Salvar log em arquivo
        log_content = log_output.getvalue()
        with open(log_file, 'w', encoding='utf-8') as f:
            f.write(log_content)
        
        print(f"\n✅ Log salvo em: {log_file}")
        print(f"📊 Tamanho do log: {len(log_content)} bytes")
    
    return success


class TeeOutput:
    """Classe para duplicar output para console e arquivo"""
    
    def __init__(self, *outputs):
        self.outputs = outputs
    
    def write(self, text):
        for output in self.outputs:
            output.write(text)
    
    def flush(self):
        for output in self.outputs:
            if hasattr(output, 'flush'):
                output.flush()


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)

