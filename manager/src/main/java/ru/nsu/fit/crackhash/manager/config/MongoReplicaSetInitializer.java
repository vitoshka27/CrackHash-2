package ru.nsu.fit.crackhash.manager.config;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

import javax.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;

@Configuration
public class MongoReplicaSetInitializer {

    private static final Logger log = LoggerFactory.getLogger(MongoReplicaSetInitializer.class);

    @Value("${spring.data.mongodb.uri}")
    private String mongoUri;

    @PostConstruct
    public void init() {
        log.info("Starting MongoDB Replica Set initialization check...");

        // Extract the first host from the URI to connect directly
        // URI format: mongodb://mongo1:27017,mongo2:27017,mongo3:27017/crackhash?replicaSet=rs0
        String baseUri = mongoUri.split("\\?")[0];
        String hostsPart = baseUri.replace("mongodb://", "");
        if (hostsPart.contains("/")) {
            hostsPart = hostsPart.split("/")[0];
        }
        String firstHost = hostsPart.split(",")[0];

        // Use directConnection=true to avoid the driver's replica set discovery during init
        String connectionString = "mongodb://" + firstHost + "/admin?directConnection=true";
        log.info("Connecting directly to {} for initialization...", connectionString);

        try (MongoClient client = MongoClients.create(connectionString)) {
            try {
                // Check if already initialized
                client.getDatabase("admin").runCommand(new Document("replSetGetStatus", 1));
                log.info("MongoDB Replica Set is already initialized.");
            } catch (Exception e) {
                log.info("Replica Set not initialized ({}). Initiating...", e.getMessage());

                Document config = new Document("_id", "rs0");
                List<Document> members = new ArrayList<>();
                members.add(new Document("_id", 0).append("host", "mongo1:27017"));
                members.add(new Document("_id", 1).append("host", "mongo2:27017"));
                members.add(new Document("_id", 2).append("host", "mongo3:27017"));
                config.append("members", members);

                try {
                    client.getDatabase("admin").runCommand(new Document("replSetInitiate", config));
                    log.info("MongoDB Replica Set initiated successfully!");
                    // Give it a moment to settle
                    Thread.sleep(2000);
                } catch (Exception ex) {
                    log.warn("Failed to initiate Replica Set: {}. It might be in progress or already done.", ex.getMessage());
                }
            }
        } catch (Exception e) {
            log.error("Critical error during MongoDB initialization: {}", e.getMessage());
        }
    }
}
