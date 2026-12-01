# ERADS Dispatch Service

The dispatch service is a Spring Boot Kafka consumer in the Emergency Response and Ambulance Dispatch System (ERADS). It receives emergency-created events published by the emergency service, validates the event type, and logs dispatch-relevant emergency data.

The service currently consumes events for observability and downstream dispatch implementation. It does not create database records or expose dispatch REST endpoints yet.

## Project Overview

ERADS is a Java 25 microservices project with service discovery, API routing, event delivery, and PostgreSQL persistence.

```text
Emergency Client
      |
      | HTTP
      v
API Gateway :8080
      |
      v
Emergency Service :8081 ----> PostgreSQL
      |
      | transactional outbox
      v
Kafka topic: emergency.events
      |
      v
Dispatch Service :8082
```

## Workspace Modules

| Module | Port | Responsibility |
| --- | --- | --- |
| `discovery-server` | `8761` | Eureka service registry |
| `api-gateway` | `8080` | Routes public API requests to registered services |
| `emergency-service` | `8081` | Creates, tracks, lists, and updates emergencies |
| `dispatch-service` | `8082` | Consumes emergency events for dispatch processing |
| `eards-events` | Maven library | Shared event records, envelopes, types, and topic constants |
| `kafka` | `9092` / `8089` | Local Kafka broker, ZooKeeper, and Kafka UI |

## Project Structure

```text
dispatch-service/
├── mvnw
├── mvnw.cmd
├── pom.xml
├── README.md
└── src/
    ├── main/
    │   ├── java/
    │   │   └── com/eards/dispatch_service/
    │   │       ├── DispatchServiceApplication.java
    │   │       └── messaging/
    │   │           └── EmergencyEventsListener.java
    │   └── resources/
    │       └── application.yml
    └── test/
        └── java/
            └── com/eards/dispatch_service/
                └── DispatchServiceApplicationTests.java
```

### Main Components

- `DispatchServiceApplication` starts the Spring Boot application.
- `EmergencyEventsListener` listens to `emergency.events`.
- The listener deserializes the event envelope and processes only `EmergencyCreated` events.
- Kafka record headers are used to identify `eventType`.
- Eureka registers the service as `dispatch-service`.

## Technology Stack

- Java 25
- Spring Boot 4.2.0
- Spring Cloud 2026.0.0
- Spring Kafka
- Spring Web MVC
- Spring Actuator
- Netflix Eureka Client
- Apache Kafka
- Jackson
- Lombok
- Maven Wrapper

## Kafka Configuration

The dispatch service consumes from:

```text
Topic: emergency.events
Consumer group: dispatch-service
Bootstrap server: localhost:9092
Offset reset: earliest
Key deserializer: StringDeserializer
Value deserializer: StringDeserializer
```

The listener requires the Kafka message to contain an `eventType` header. It currently supports:

```text
EMERGENCY_CREATED
```

Unknown event types are ignored, and records without an `eventType` header are skipped.

## Eureka and Service Configuration

The service uses Eureka at:

```text
http://localhost:8761/eureka/
```


## Prerequisites

- JDK 25
- Maven or the included `mvnw.cmd`
- Docker and Docker Compose
- Eureka server running on port `8761`
- Kafka and ZooKeeper running on port `9092`
- `eards-events` installed in the local Maven repository

## Local Setup

Run all commands from the `ERADS` workspace directory.

### 1. Start Kafka

```powershell
cd kafka
docker compose up -d
```

Kafka UI is available at `http://localhost:8089`.

### 2. Install Shared Events

```powershell
cd ..\eards-events
.\mvnw.cmd clean install
```

### 3. Start Eureka

Open a separate terminal:

```powershell
cd discovery-server
.\mvnw.cmd spring-boot:run
```

Open `http://localhost:8761`.

### 4. Start the Emergency Service

Configure the required PostgreSQL variables first:

```powershell
$env:DB_HOST="localhost"
$env:DB_PORT="5432"
$env:DB_NAME="erads_emergency_service_db"
$env:DB_USERNAME="your_db_username"
$env:DB_PASSWORD="your_db_password"

cd emergency-service
.\mvnw.cmd spring-boot:run
```

### 5. Start the Dispatch Service

Open a separate terminal:

```powershell
cd dispatch-service
.\mvnw.cmd spring-boot:run
```

The service starts on `http://localhost:8082`.

## Build and Test

Build and test the dispatch service:

```powershell
cd dispatch-service
.\mvnw.cmd clean test
.\mvnw.cmd clean package
```

The generated executable JAR is located at:

```text
dispatch-service\target\dispatch-service-0.0.1-SNAPSHOT.jar
```

Run the packaged application:

```powershell
java -jar target\dispatch-service-0.0.1-SNAPSHOT.jar
```

## Verify the Integration

1. Confirm Eureka is running at `http://localhost:8761`.
2. Confirm Kafka is running on `localhost:9092`.
3. Confirm the dispatch service is registered in Eureka.
4. Create an emergency through `http://localhost:8080/api/emergencies`.
5. Confirm an `EmergencyCreated` event appears in the `emergency.events` Kafka topic.
6. Check the dispatch-service terminal for a received-event log.

Example emergency event payload:

```json
{
  "eventId": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "eventType": "EMERGENCY_CREATED",
  "eventVersion": 1,
  "occurredAt": "2026-12-01T16:14:55Z",
  "aggregateId": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "source": "emergency-service",
  "data": {
    "emergencyId": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
    "type": "MEDICAL",
    "priority": "HIGH",
    "description": "Patient needs urgent medical assistance",
    "status": "REPORTED",
    "aggregateVersion": 1
  }
}
```

## Current Limitations

- The dispatch service only logs consumed events.
- Dispatch assignment, persistence, REST APIs, and status workflows are not implemented.
- Kafka health is not yet protected by retry or dead-letter-topic configuration.
- Processed event tracking is not implemented in this module.
- Authentication and authorization are not configured.

## Related Documentation

- Emergency service details: `..\emergency-service\READme.md`
- Kafka Compose configuration: `..\kafka\docker-compose.yml`
- API gateway routes: `..\api-gateway\src\main\resources\application.yaml`

## License

No license has been defined for this project.