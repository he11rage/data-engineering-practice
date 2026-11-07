FROM spark:3.5.5-java17-python3

USER root

RUN python3 -c "from pathlib import Path; from urllib.request import urlretrieve; base='https://repo.maven.apache.org/maven2'; jars={'delta-spark_2.12-3.3.2.jar': f'{base}/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar', 'delta-storage-3.3.2.jar': f'{base}/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar', 'hadoop-aws-3.3.4.jar': f'{base}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar', 'aws-java-sdk-bundle-1.12.262.jar': f'{base}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar'}; [urlretrieve(url, Path('/opt/spark/jars') / name) for name, url in jars.items()]"

RUN echo "4e92085d5d794cf949c50bb665b91384857cad58680c2d0bfc9c7ad353e98e85  /opt/spark/jars/delta-spark_2.12-3.3.2.jar" | sha256sum --check --strict \
    && echo "c096975a2ca97ccc9b4005aa5cce16c9ac3903139d340da6665b66ace67d7c36  /opt/spark/jars/delta-storage-3.3.2.jar" | sha256sum --check --strict \
    && echo "53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a  /opt/spark/jars/hadoop-aws-3.3.4.jar" | sha256sum --check --strict \
    && echo "873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5  /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar" | sha256sum --check --strict

WORKDIR /opt/course
