Kafka running - 

cd C:\kafka_2.13-3.9.0

Start Zookeeper - 

.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties

Start server -
.\bin\windows\kafka-server-start.bat .\config\server.properties

Start Producer -

cd \bin\windows

C:\kafka_2.13-3.9.0\bin\windows>kafka-console-producer.bat --broker-list localhost:9092 --topic kafkatutorial

Start Intellij Project - E:\courses\KAFKAStreaming
