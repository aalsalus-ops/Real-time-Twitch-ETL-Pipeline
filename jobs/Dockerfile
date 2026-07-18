# This docker file is used to create a docker image for the spark job that will be run on the cluster. It installs the necessary dependencies and copies the spark job code into the image.
FROM debian:12-slim
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y procps tini libjemalloc2 && \
    rm -rf /var/lib/apt/lists/*
ENV LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
ENV CONDA_HOME=/opt/miniforge3
ENV PYSPARK_PYTHON=${CONDA_HOME}/bin/python
ENV PATH=${CONDA_HOME}/bin:${PATH}
ADD https://github.com/conda-forge/miniforge/releases/latest/download/Miniforge3-Linux-x86_64.sh .
RUN bash Miniforge3-Linux-x86_64.sh -b -p /opt/miniforge3 \
  && ${CONDA_HOME}/bin/conda config --system --set always_yes True \
  && ${CONDA_HOME}/bin/conda config --system --set auto_update_conda False \
  && ${CONDA_HOME}/bin/conda config --system --set channel_priority strict
RUN ${CONDA_HOME}/bin/mamba install -n base \
    emoji \
    langcodes \
    scipy \
    pandas \
    numpy
RUN ${PYSPARK_PYTHON} -m pip install unicodedata2
RUN groupadd -g 1099 spark && \
    useradd -u 1099 -g 1099 -d /home/spark -m spark
USER spark