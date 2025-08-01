#!/bin/bash
rm -rf sigivest_apis
rm -rf google
mkdir sigivest_apis
python -m grpc_tools.protoc -I ../apis --pyi_out=./sigivest_apis --python_out=./sigivest_apis --grpc_python_out=./sigivest_apis $(find ../apis -iname "*.proto") 
mv sigivest_apis/google .