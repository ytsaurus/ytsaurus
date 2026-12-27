from pathlib import Path
import subprocess
import sys


def main():
    tool, source, target = sys.argv[1:]
    if Path(source).resolve() == Path(target).resolve():
        raise ValueError("The runtime server must be a separate output")
    subprocess.run([tool, "-S", "-x", "-o", target, source], check=True)
    Path(target).chmod(0o755)


if __name__ == "__main__":
    main()
