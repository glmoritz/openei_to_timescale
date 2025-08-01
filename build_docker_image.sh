#!/bin/bash
sudo docker build -t sigivest/conf --no-cache --build-arg GIT_HASH=`git rev-parse HEAD` --build-arg GIT_REMOTE=`git config --get remote.origin.url` -f Dockerfile . 
sudo docker tag sigivest/conf sigivest.eletrica.eng.br/repo/sigivest/conf:latest
sudo docker push sigivest.eletrica.eng.br/repo/sigivest/conf:latest