"""Start ledger + presence + gateway together:  python run_all.py"""
import subprocess
import sys

MODULES = ["server.tcp_ledger", "server.udp_presence", "server.gateway"]


def main():
    procs = [subprocess.Popen([sys.executable, "-m", module]) for module in MODULES]
    print("\nSmartSplit running -> http://localhost:8080   (Ctrl+C to stop)\n")
    try:
        for proc in procs:
            proc.wait()
    except KeyboardInterrupt:
        pass
    finally:
        for proc in procs:
            proc.terminate()


if __name__ == "__main__":
    main()
