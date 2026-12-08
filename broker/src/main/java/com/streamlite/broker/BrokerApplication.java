package com.streamlite.broker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Spring Boot entry point of the Streamgres broker: an event-streaming platform on PostgreSQL
 * and TimescaleDB, with REST topic management and ingestion, gRPC consumer streaming with
 * consumer groups, and the platform API behind the web console.
 *
 * {@code @EnableAsync} is required for the {@code @Async} partition table creation in
 * {@link com.streamlite.broker.partition.builder.BasePartitionBuilder}.
 */
@EnableAsync
@SpringBootApplication
public class BrokerApplication {

	/** Starts the application context (HTTP and gRPC servers), then prints the startup banner. */
	public static void main(String[] args) {
		SpringApplication.run(BrokerApplication.class, args);
		System.out.println("🚀🚀🚀 Welcome to Streamgres Broker --- Event Streaming Platform 🚀🚀🚀");
		System.out.println("""
				
				░██████╗████████╗██████╗░███████╗░█████╗░███╗░░░███╗░██████╗░██████╗░███████╗░██████╗
				██╔════╝╚══██╔══╝██╔══██╗██╔════╝██╔══██╗████╗░████║██╔════╝░██╔══██╗██╔════╝██╔════╝
				╚█████╗░░░░██║░░░██████╔╝█████╗░░███████║██╔████╔██║██║░░██╗░██████╔╝█████╗░░╚█████╗░
				░╚═══██╗░░░██║░░░██╔══██╗██╔══╝░░██╔══██║██║╚██╔╝██║██║░░╚██╗██╔══██╗██╔══╝░░░╚═══██╗
				██████╔╝░░░██║░░░██║░░██║███████╗██║░░██║██║░╚═╝░██║╚██████╔╝██║░░██║███████╗██████╔╝
				╚═════╝░░░░╚═╝░░░╚═╝░░╚═╝╚══════╝╚═╝░░╚═╝╚═╝░░░░░╚═╝░╚═════╝░╚═╝░░╚═╝╚══════╝╚═════╝░
				""");
	}

}
