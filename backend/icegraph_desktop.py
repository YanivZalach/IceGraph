import sys

from desktop.launcher import SERVER_ARGUMENT, run_launcher

if __name__ == "__main__":
    if SERVER_ARGUMENT in sys.argv[1:]:
        from main import run_server

        run_server()
    else:
        sys.exit(run_launcher())
