package ru.nsu.fit.crackhash.manager.model.entity;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import ru.nsu.fit.crackhash.manager.model.RequestState;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

@Document(collection = "requests")
public class RequestEntity {
    @Id
    private String id;
    
    private RequestState.Status status;
    private List<String> data = new ArrayList<>();
    
    private int partCount;
    private List<Integer> completedPartNumbers = new ArrayList<>();
    
    private long startTime;
    
    // Original request fields, useful for resending if needed
    private String hash;
    private int maxLength;
    
    // Flag to mark if this request failed to be sent to RabbitMQ initially
    private boolean unsent;

    public RequestEntity() {}

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public RequestState.Status getStatus() { return status; }
    public void setStatus(RequestState.Status status) { this.status = status; }

    public List<String> getData() { return data; }
    public void setData(List<String> data) { this.data = data; }

    public int getPartCount() { return partCount; }
    public void setPartCount(int partCount) { this.partCount = partCount; }

    public List<Integer> getCompletedPartNumbers() { return completedPartNumbers; }
    public void setCompletedPartNumbers(List<Integer> completedPartNumbers) { this.completedPartNumbers = completedPartNumbers; }

    public long getStartTime() { return startTime; }
    public void setStartTime(long startTime) { this.startTime = startTime; }

    public String getHash() { return hash; }
    public void setHash(String hash) { this.hash = hash; }

    public int getMaxLength() { return maxLength; }
    public void setMaxLength(int maxLength) { this.maxLength = maxLength; }

    public boolean isUnsent() { return unsent; }
    public void setUnsent(boolean unsent) { this.unsent = unsent; }
}
