"""神都出行各模块共用的本地 Spark 入口。"""

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def project_path(*parts: str) -> str:
    """从项目根目录拼接绝对路径，避免受启动目录影响。"""
    return str(ROOT.joinpath(*parts))


# 在导入 PySpark 前让驱动和工作进程使用同一个 Python 解释器。
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
# 本地模式通过回环地址通信，避免连到虚拟网卡。
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

if os.name == "nt":
    import ctypes

    # 优先使用本机的 JDK 21，避免系统 PATH 中的 Java 8。
    java_home = Path(r"D:\jdk21")
    if not java_home.is_dir():
        java_home = Path(os.environ.get("JAVA_HOME", java_home))
    if not (java_home / "bin" / "javac.exe").is_file():
        raise FileNotFoundError("请将 JAVA_HOME 指向 JDK 17 或项目使用的 JDK 21")
    if 'JAVA_VERSION="1.8' in (java_home / "release").read_text(encoding="utf-8"):
        raise RuntimeError("当前 JAVA_HOME 指向 JDK 8，请改用 JDK 17 或 21")
    os.environ["JAVA_HOME"] = str(java_home)

    # Spark 的启动脚本需要按控制台编码读回含中文的 Java 类路径。
    if ctypes.windll.kernel32.GetConsoleOutputCP() == 65001:
        options = os.environ.get("JAVA_TOOL_OPTIONS", "")
        os.environ["JAVA_TOOL_OPTIONS"] = (options + " -Dstdout.encoding=UTF-8").strip()

    # 优先使用课件指定的 Windows 工具，也支持已有的 HADOOP_HOME。
    hadoop_home = ROOT / "tools" / "hadoop"
    if not (hadoop_home / "bin" / "winutils.exe").is_file():
        hadoop_home = Path(os.environ.get("HADOOP_HOME", hadoop_home))
    for filename in ("winutils.exe", "hadoop.dll"):
        if not (hadoop_home / "bin" / filename).is_file():
            raise FileNotFoundError(f"请在 {hadoop_home / 'bin'} 中放入 {filename}")
    os.environ["HADOOP_HOME"] = str(hadoop_home)
    os.environ["PATH"] = os.pathsep.join(
        [str(java_home / "bin"), str(hadoop_home / "bin"), os.environ["PATH"]]
    )

import pyspark  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from .spark_worker import configure_serialization  # noqa: E402

# 直接定位当前解释器安装的 Spark，跳过 Windows 批处理的路径编码转换。
os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)
configure_serialization()


def _gateway_popen(command, **kwargs):
    """将 PySpark 3.5.3 退出时的 Windows 清理提示转换为当前控制台编码。"""
    if command[:3] != ["cmd", "/c", "taskkill"]:
        return subprocess.Popen(command, **kwargs)

    # 独立的隐藏控制台使用 Windows OEM 编码，中文系统通常为 GBK。
    process = subprocess.Popen(
        command,
        creationflags=subprocess.CREATE_NO_WINDOW,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="oem",
        errors="replace",
    )
    message, _ = process.communicate()
    stream = sys.stderr if process.returncode else sys.stdout
    # Windows 管道的 Python 默认编码可能仍为 GBK，按接收端的 UTF-8 输出。
    if hasattr(stream, "buffer") and not os.environ.get("PYTHONIOENCODING"):
        stream.flush()
        stream.buffer.write(message.encode("utf-8"))
    else:
        stream.write(message)
    return process


if os.name == "nt" and sys.stdout is not None and not sys.stdout.isatty():
    # PyCharm 通过管道接收输出。只适配 PySpark 网关，保留系统终端的原生行为。
    from pyspark import java_gateway

    java_gateway.Popen = _gateway_popen


def get_spark(app_name="shendu-mobility", master="local[4]", memory="2g") -> SparkSession:
    """创建或复用本地 Spark 会话，默认使用 4 个线程。"""
    warehouse = project_path("data", "warehouse")
    local_dir = project_path("data", "tmp")
    os.makedirs(warehouse, exist_ok=True)
    os.makedirs(local_dir, exist_ok=True)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", memory)  # 驱动进程的 JVM 堆内存
        .config("spark.sql.shuffle.partitions", "8")  # 限制单机聚合时的分区数
        .config("spark.sql.warehouse.dir", warehouse.replace("\\", "/"))  # 托管表存储位置
        .config("spark.local.dir", local_dir)  # 缓存和 shuffle 临时文件
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")  # 关闭 Arrow 转换
        .config("spark.ui.showConsoleProgress", "false")  # 隐藏控制台进度条
    )
    if os.name == "nt" and sys.version_info >= (3, 12):
        # Windows 下显式刷新工作进程的结果，避免退出时连接提前关闭。
        builder.config("spark.executorEnv.PYTHONPATH", str(ROOT))
        builder.config("spark.python.worker.module", "src.common.spark_worker")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # 保留警告和错误
    return spark
