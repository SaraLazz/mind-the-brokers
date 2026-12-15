"""Build the optional native event queue using the local C++ compiler."""
from pathlib import Path
import os
import shlex
import subprocess
import sys
import sysconfig


def main():
    root = Path(__file__).resolve().parent
    source = root / "mqtt_event_sim/native_engine.cpp"
    target = source.with_name("_native_engine" + sysconfig.get_config_var("EXT_SUFFIX"))
    temporary = target.with_name(target.name + ".building")
    compiler = shlex.split(os.environ.get("CXX", "g++"))
    includes = sorted({sysconfig.get_path("include"), sysconfig.get_path("platinclude")})
    command = [*compiler, "-std=c++17", "-O3", "-DNDEBUG", "-shared", "-fPIC", "-Wall", "-Wextra",
               "-Wno-missing-field-initializers", "-Wno-cast-function-type",
               *("-I" + path for path in includes), str(source), "-o", str(temporary)]
    subprocess.run(command, check=True)
    temporary.replace(target)
    subprocess.run([sys.executable, "-c", "from mqtt_event_sim.engine import BACKEND; print(BACKEND)"],
                   cwd=root, check=True)
    print(target)


if __name__ == "__main__":
    main()
