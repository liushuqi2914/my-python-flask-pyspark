"""在新版 Windows Python 退出前，将工作进程的缓冲数据发给 JVM。"""

import os
import sys

from pyspark import serializers


def configure_serialization():
    """让驱动和工作进程使用能处理新版 Python 函数的 cloudpickle。"""
    if sys.version_info >= (3, 13):
        import cloudpickle

        serializers.cloudpickle = cloudpickle


if __name__ == "__main__":
    from pyspark.java_gateway import local_connect_and_auth
    from pyspark.worker import main

    configure_serialization()
    port = int(os.environ["PYTHON_WORKER_FACTORY_PORT"])
    secret = os.environ["PYTHON_WORKER_FACTORY_SECRET"]
    stream, connection = local_connect_and_auth(port, secret)
    with connection, stream:
        serializers.write_int(os.getpid(), stream)
        stream.flush()
        main(stream, stream)
