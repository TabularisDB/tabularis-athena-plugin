"""Launch the driver from source or with its packaged dependencies."""
import json
from pathlib import Path
import sys
import sysconfig


def report_startup_error(message):
    """Return a protocol error that Tabularis can show in its settings."""
    for line in iter(lambda: sys.stdin.buffer.readline(1048577), b""):
        if len(line) > 1048576:
            break
        try:
            request = json.loads(line)
        except ValueError:
            continue
        if not isinstance(request, dict) or "id" not in request:
            continue
        response = {"jsonrpc": "2.0", "id": request["id"]}
        shutdown = request.get("method") == "shutdown"
        if shutdown:
            response["result"] = None
        else:
            response["error"] = {"code": -32000, "message": message}
        print(json.dumps(response), flush=True)
        if shutdown:
            break


if __name__ == "__main__":
    vendor = Path(__file__).resolve().parent / "_vendor"
    if vendor.is_dir():
        if (not (3, 11) <= sys.version_info[:2] < (3, 16)
                or sys.implementation.name != "cpython" or sysconfig.get_config_var("Py_GIL_DISABLED")):
            version = ".".join(map(str, sys.version_info[:2]))
            report_startup_error(
                "This Athena package supports standard CPython 3.11 through 3.15. "
                f"Tabularis launched {sys.implementation.name} {version}. "
                "Set the path to a supported interpreter in the Athena plugin settings."
            )
            raise SystemExit
        sys.path.insert(0, str(vendor))

    from athena_plugin.rpc import main

    main()
