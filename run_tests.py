#!/usr/bin/env python3
"""
Script de Testes 100% Automatizado
Executa todos os testes do projeto e gera relatório completo
"""

import sys
import os
import time
from datetime import datetime

# Adiciona o diretório raiz ao path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def print_header():
    """Imprime cabeçalho do relatório"""
    print("\n" + "=" * 80)
    print(" " * 20 + "RELATÓRIO DE TESTES AUTOMATIZADOS")
    print(" " * 15 + "Projeto: Protocolos RDT e TCP sobre UDP")
    print("=" * 80)
    print(f"Data/Hora: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 80 + "\n")

def run_tests():
    """Executa todos os testes"""
    try:
        # Importa o módulo de testes
        from testes.test_completo import main
        
        print("🚀 Iniciando execução de todos os testes...\n")
        print("-" * 80)
        
        # Executa os testes
        success = main()
        
        print("\n" + "-" * 80)
        
        if success:
            print("\n✅ TODOS OS TESTES PASSARAM COM SUCESSO!")
            print("🎉 Projeto 100% funcional e testado!")
            return 0
        else:
            print("\n❌ ALGUNS TESTES FALHARAM")
            print("⚠️  Verifique os logs acima para detalhes")
            return 1
            
    except KeyboardInterrupt:
        print("\n\n⚠️  Testes interrompidos pelo usuário")
        return 130
    except Exception as e:
        print(f"\n\n❌ ERRO FATAL: {e}")
        import traceback
        traceback.print_exc()
        return 1

def main():
    """Função principal"""
    print_header()
    
    exit_code = run_tests()
    
    print("\n" + "=" * 80)
    print("Execução concluída")
    print("=" * 80 + "\n")
    
    sys.exit(exit_code)

if __name__ == "__main__":
    main()

