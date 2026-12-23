import os
from pathlib import Path
from sys import platform

import jpype

ISTHMUS_JAR = Path(__file__).parent.parent.parent / "jars" / "isthmus.jar"

if not ISTHMUS_JAR.is_file():
    raise FileNotFoundError(
        "Isthmus JAR not found. Run `python scripts/download_isthmus.py`."
    )


the_java_home = "CONDA_PREFIX"
if "JAVA_HOME" in os.environ:
    the_java_home = "JAVA_HOME"

java_home_path = os.environ[the_java_home]
jvm_path = java_home_path

if not os.path.isfile(jvm_path):
    if platform == "darwin":
        jvm_path = java_home_path + "/lib/libjli.dylib"
        jpype.startJVM("--enable-preview", convertStrings=True, jvmpath=jvm_path)
    elif platform == "linux":
        jvm_path = java_home_path + "/lib/server/libjvm.so"
        if not jpype.isJVMStarted():
            jpype.startJVM(convertStrings=True, jvmpath=jvm_path)

jpype.addClassPath(ISTHMUS_JAR)

ArrayListClass = jpype.JClass("java.util.ArrayList")
ListClass = jpype.JClass("java.util.List")
SqlToSubstraitClass = jpype.JClass("io.substrait.isthmus.SqlToSubstrait")
CreateStatementParserClass = jpype.JClass(
    "io.substrait.isthmus.sql.SubstraitCreateStatementParser"
)
