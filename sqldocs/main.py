import sys
from pathlib import Path

from sqldocs import generate_doc


def main():
    if len(sys.argv) != 2:
        print("Uso: python -m sqldocs.main ruta/al/archivo.sql > salida.html", file=sys.stderr)
        sys.exit(1)
    sql_content = Path(sys.argv[1]).read_text(encoding="utf-8")
    print(generate_doc(sql_content))


if __name__ == "__main__":
    main()
