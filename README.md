# Distributed-Rate-Limiter
a reactive API Gateway in Java/Spring Boot that protects backend microservices from traffic spikes using atomic Redis Lua scripts (Token Bucket and Sliding Window Counter) across clustered instances, while asynchronously streaming blocked-request audit logs through Kafka so monitoring never slows down live user traffic
