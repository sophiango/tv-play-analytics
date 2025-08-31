from pyflink.java_gateway import get_gateway
gateway = get_gateway()
jvm = gateway.jvm

jars = gateway.jvm.org.apache.flink.configuration.Configuration().toMap().toString()
print(jars)