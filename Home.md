# Apache Kafka 개념

## 1 Apache Kafka 소개

> 여러 대의 분산서버에서 대량의 데이터를 처리하는 분산 메시징 시스템

- 2011년 LinkedIn 에서 로그처리를 위해서 개발됨
- 공식 웹: https://kafka.apache.org/

![Apache Kafka](https://images.ctfassets.net/8vofjvai1hpv/44dWd6zER4khIrMsHfYUW8/da88fd9313b7b4c9750f564c7374ce0d/where_apache_fits_in.png?w=960&fl=progressive&q=100)

### 1-1 Kafka의 특징

| 특징   | 설명                                          |
| ------ | --------------------------------------------- |
| 확장성 | 여러 서버로 scale out 구성 가능               |
| 영속성 | 메시지 데이터를 디스크에 보관하여 영속성 유지 |
| 유연성 | 다양한 제품을 연결 가능                       |
| 신뢰성 | 메시지의 전달은 보증함 (설정에 따라 다름)     |

### 1-2 kafka 개발 목적

- 높은 처리량으로 실시간 처리
- 임의의 타이밍에 데이터를 읽음
- 다양한 프로덕트와 쉽게 연동
- 메시지를 잃지 않음



## 2 구성요소

### 2-1 MQ 구조

![기본개념](https://kafka.apache.org/images/producer_consumer.png)

Message Queue는 일반적으로 위와 같은 구조를 가집니다

| 항목     | 설명                        |
| -------- | --------------------------- |
| producer | Message 를 발행하는 발행자  |
| consumer | Message를 수신하는 수신자   |
| broker   | Message를 중계해주는 시스템 |

Kafka 시스템은 cluster 구조를 가지며 2.x 버전까지는 Kafka broker 간의 meta정보 관리를 Zookeer 를 활용하여 관리합니다. 

Consumer 의 경우 단일 수신자인 경우 consumer id 를 발급받아 서버 1대에서 사용할 수도 있고, consumer 가 여러대로 구성되어있다면(container 환경으로 가면서 동일 기능을 하는 container가 여러대가 되는 경우가 많음) Consumer Group Id 를 통해 그룹 내 1대의 인스턴스만 메시지를 수신하여 메시지 중복수신이 되지 않도록 설정할 수도 있습니다.

### 2-2 Topic 구조

![Kafka Topic관리](https://kafka.apache.org/images/log_anatomy.png)

Apache Kafka 의 메시지 관리는 위와같이 Topic과 Topic별 partition으로 관리됩니다.

| 항목      | 특징                                                         |
| --------- | ------------------------------------------------------------ |
| topic     | 메시지의 용도에 따른 구분 개념. unique해야함                 |
| partition | 실질적인 메시지가 저장되는 위치<br />- partition 내의 message는 순서를 가짐. <br />- topic 은 데이터 병렬처리를위해 파티션을 분산하여 사용 |

### 2-3 Consumer의 데이터 Read

![ConsumerLAG](https://kafka.apache.org/11/images/log_consumer.png)

Kafka의 message 를 수신하는 consumer 는 각기 고유의 consumer id 혹은 counsumer group id 를 가진다.

특정 Topic 의 message 를 수신할 수 있는 consumer 서비스가 잠시 중단되었다가 재시작 되는 경우가 있다면 중단된 시간동안 topic 에 수신된 message 정보를 재시작 후 한꺼번에 받게 된다.

이렇게 받을 수 있는 이유는 kafka 서버에서 consumer (혹은 consumer group)이 어떤 message 까지를 수신했는지 offset 을 기록하여 관리하기 때문이다.

예를 들어, 위 그림과 같이 Consumer A 가 offset 9 번까지 수신했다가 서비스가 재시작되어 그 사이에 message 는 11번까지 수신되었다면 consumer lag 은 2(11-9) 만큼 발생하게 되고, 해당 메시지는 consumer 서비스 재시작 완료 후 재 송신되고, offset 은 11로 변경된다.

※ 서비스 재시작 시 어떤 offset 부터 읽을지에 대한 정택을 설정하는 부분도 있다. 



## 3 예제



### 3-1 Producer

```java
Map<String, Object> configs = new HashMap<>();
configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "182.195.128.123:9092,182.195.128.124:9092");
configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
ProducerFactory factory = new DefaultKafkaProducerFactory(configs);

KafkaTemplate kafkaTemplate = new KafkaTemplate(factory);

kafkaTemplate.send("TOPIC", "MESSAGEKEY", new Object()/* payload */);
```



### 3-2 Consumer

```java
@KafkaListener(topics = {"TOPIC"}, groupId = "consumerGroupId", containerFactory="containerFactory")
public void kafkaListener(
		@Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
		@Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
		@Header(KafkaHeaders.RECEIVED_MESSAGE_KEY) String messageKey,
		@Payload Object payload
) {
    ...
}
```







# 참고

### 참고문헌

- https://kafka.apache.org/documentation/# - Kafka 공식 문서
- https://helloino.tistory.com/54 - Kafka 기본 구조
- 『실전 카프카 개발부터 운영까지』, 고승범 지음, 책만, 2021
