package ru.nsu.fit.crackhash.manager.service;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import ru.nsu.fit.crackhash.manager.config.RabbitConfig;
import ru.nsu.fit.crackhash.manager.model.CrackRequestDTO;
import ru.nsu.fit.crackhash.manager.model.RequestState;
import ru.nsu.fit.crackhash.manager.model.StatusResponseDTO;
import ru.nsu.fit.crackhash.manager.model.entity.RequestEntity;
import ru.nsu.fit.crackhash.manager.repository.RequestRepository;
import ru.nsu.fit.crackhash.model.CrackHashManagerRequest;
import ru.nsu.fit.crackhash.model.CrackHashWorkerResponse;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.PostConstruct;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class ManagerService {

    private static final Logger log = LoggerFactory.getLogger(ManagerService.class);

    private final RequestRepository requestRepository;
    private final RabbitTemplate rabbitTemplate;
    private final RabbitAdmin rabbitAdmin;
    private final MongoTemplate mongoTemplate;
    private final ExecutorService rabbitSenderExecutor;
    private final Counter acceptedRequestsCounter;
    private final Counter completedRequestsCounter;
    private final Counter errorRequestsCounter;
    private final Counter cancelledRequestsCounter;

    @Value("${crackhash.part-count:3}")
    private int partCount;

    @Value("${crackhash.timeout:600000}")
    private long timeoutMillis;

    private static final List<String> ALPHABET_SYMBOLS = Arrays.asList(
            "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m",
            "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
            "0", "1", "2", "3", "4", "5", "6", "7", "8", "9");

    public ManagerService(RequestRepository requestRepository, RabbitTemplate rabbitTemplate, MongoTemplate mongoTemplate, MeterRegistry meterRegistry) {
        this.requestRepository = requestRepository;
        this.rabbitTemplate = rabbitTemplate;
        this.rabbitAdmin = new RabbitAdmin(rabbitTemplate.getConnectionFactory());
        this.mongoTemplate = mongoTemplate;
        this.rabbitSenderExecutor = Executors.newCachedThreadPool();
        
        this.acceptedRequestsCounter = Counter.builder("crackhash.requests.accepted")
                .description("Total number of crack requests accepted")
                .register(meterRegistry);
        this.completedRequestsCounter = Counter.builder("crackhash.requests.completed")
                .description("Total number of crack requests completed")
                .register(meterRegistry);
        this.errorRequestsCounter = Counter.builder("crackhash.requests.errors")
                .description("Total number of crack requests that timed out or failed")
                .register(meterRegistry);
        this.cancelledRequestsCounter = Counter.builder("crackhash.requests.cancelled")
                .description("Total number of crack requests cancelled by the user")
                .register(meterRegistry);
                
        io.micrometer.core.instrument.Gauge.builder("crackhash.requests.active", requestRepository, 
                repo -> repo.countByStatus(RequestState.Status.IN_PROGRESS))
                .description("Number of requests currently in progress")
                .register(meterRegistry);
    }

    public String crackHash(CrackRequestDTO request) {
        String requestId = UUID.randomUUID().toString();
        
        RequestEntity entity = new RequestEntity();
        entity.setId(requestId);
        entity.setHash(request.getHash());
        entity.setMaxLength(request.getMaxLength());
        entity.setStatus(RequestState.Status.IN_PROGRESS);
        entity.setPartCount(partCount);
        entity.setCompletedPartNumbers(new java.util.ArrayList<>());
        entity.setStartTime(System.currentTimeMillis());
        entity.setUnsent(true);
        
        // Save to DB before sending - гарантированное сохранение
        requestRepository.save(entity);
        acceptedRequestsCounter.increment();
        log.info("Task {} accepted and saved. Hash: {}, MaxLen: {}. Splitting into {} parts.", requestId, request.getHash(), request.getMaxLength(), partCount);

        // Асинхронная отправка в RabbitMQ
        CompletableFuture.runAsync(() -> sendPartsToQueue(entity), rabbitSenderExecutor);

        return requestId;
    }

    private void sendPartsToQueue(RequestEntity entity) {
        // Не отправляем отмененные задачи
        if (entity.getStatus() == RequestState.Status.CANCELLED) {
            log.info("Task {} is CANCELLED. Not sending to queue.", entity.getId());
            entity.setUnsent(false);
            requestRepository.save(entity);
            return;
        }
        
        boolean allSent = true;
        for (int pNum = 1; pNum <= entity.getPartCount(); pNum++) {
            // Проверяем статус перед каждой отправкой
            RequestEntity currentEntity = requestRepository.findById(entity.getId()).orElse(null);
            if (currentEntity == null || currentEntity.getStatus() == RequestState.Status.CANCELLED) {
                log.info("Task {} was CANCELLED during send. Stopping.", entity.getId());
                return;
            }
            
            CrackHashManagerRequest managerRequest = new CrackHashManagerRequest();
            managerRequest.setRequestId(entity.getId());
            managerRequest.setPartNumber(pNum);
            managerRequest.setPartCount(entity.getPartCount());
            managerRequest.setHash(entity.getHash());
            managerRequest.setMaxLength(entity.getMaxLength());

            CrackHashManagerRequest.Alphabet alphabet = new CrackHashManagerRequest.Alphabet();
            alphabet.getSymbols().addAll(ALPHABET_SYMBOLS);
            managerRequest.setAlphabet(alphabet);

            try {
                rabbitTemplate.convertAndSend(RabbitConfig.EXCHANGE, RabbitConfig.TASKS_ROUTING_KEY, managerRequest);
                log.debug("Dispatched Part {} of Task {} to RabbitMQ", pNum, entity.getId());
            } catch (Exception e) {
                log.error("Failed to send part {} of task {} to queue: {}", pNum, entity.getId(), e.getMessage());
                allSent = false;
            }
        }
        
        if (allSent) {
            entity.setUnsent(false);
            requestRepository.save(entity);
        }
    }

    public StatusResponseDTO getStatus(String requestId) {
        return requestRepository.findById(requestId)
                .map(entity -> {
                    List<String> data = null;
                    if (entity.getStatus() == RequestState.Status.READY) {
                        data = entity.getData();
                    }
                    return new StatusResponseDTO(entity.getStatus().name(), data);
                })
                .orElse(new StatusResponseDTO("ERROR", null));
    }

    public java.util.Optional<String> getTaskStatus(String requestId) {
        return requestRepository.findById(requestId)
                .map(entity -> entity.getStatus().name());
    }

    public void processWorkerResponse(CrackHashWorkerResponse response) {
        String requestId = response.getRequestId();
        int partNum = response.getPartNumber();
        
        // Получаем текущий статус задачи
        RequestEntity entity = requestRepository.findById(requestId).orElse(null);
        if (entity == null) {
            log.warn("Received response for unknown Task {}", requestId);
            return;
        }
        
        // Игнорием ответы от уже завершенных задач (READY, NOT_FOUND)
        if (entity.getStatus() == RequestState.Status.READY || entity.getStatus() == RequestState.Status.NOT_FOUND) {
            log.info("Task {} already completed, ignoring response for Part {}", requestId, partNum);
            return;
        }
        
        // Проверяем, не обработана ли уже эта часть
        if (entity.getCompletedPartNumbers().contains(partNum)) {
            log.info("Part {} for Task {} already completed. Ignoring duplicate.", partNum, requestId);
            return;
        }
        
        // Определяем, можно ли добавлять слова (только если задача в IN_PROGRESS)
        boolean canAddWords = (entity.getStatus() == RequestState.Status.IN_PROGRESS);
        
        // Атомарное обновление через MongoDB findAndModify
        // Для CANCELLED задач обновляем только completedPartNumbers, без проверки статуса
        Query query = Query.query(Criteria.where("_id").is(requestId)
                .and("completedPartNumbers").ne(partNum));
        
        Update update = new Update()
                .addToSet("completedPartNumbers", partNum);
        
        // Добавляем слова только если задача в IN_PROGRESS
        if (canAddWords && response.getAnswers() != null && !response.getAnswers().getWords().isEmpty()) {
            int wordCount = response.getAnswers().getWords().size();
            update.addToSet("data").each(response.getAnswers().getWords().toArray());
            log.info("Manager received Part {} for Task {} from Worker. Matches found: {}", partNum, requestId, wordCount);
        } else {
            if (!canAddWords) {
                log.info("Task {} is CANCELLED, received Part {} (no words added)", partNum, requestId);
            } else {
                log.info("Manager received Part {} for Task {} from Worker. No matches.", partNum, requestId);
            }
        }
        
        // Атомарное обновление
        RequestEntity result = mongoTemplate.findAndModify(query, update, RequestEntity.class);
        
        if (result == null) {
            log.debug("Task {} not found or part {} already completed", requestId, partNum);
            return;
        }
        
        // Проверяем, все ли части завершены
        RequestEntity updated = requestRepository.findById(requestId).orElse(null);
        if (updated != null && updated.getCompletedPartNumbers().size() == updated.getPartCount()) {
            // Определяем финальный статус: если задача была отменена - ставим CANCELLED
            RequestState.Status finalStatus;
            if (updated.getStatus() == RequestState.Status.CANCELLED) {
                finalStatus = RequestState.Status.CANCELLED;
            } else {
                finalStatus = updated.getData().isEmpty() ? RequestState.Status.NOT_FOUND : RequestState.Status.READY;
            }
            
            Update finalUpdate = new Update().set("status", finalStatus);
            mongoTemplate.findAndModify(
                Query.query(Criteria.where("_id").is(requestId)),
                finalUpdate,
                RequestEntity.class
            );
            if (finalStatus == RequestState.Status.READY || finalStatus == RequestState.Status.NOT_FOUND) {
                completedRequestsCounter.increment();
            }
            log.info("Task {} completed with status: {}", requestId, finalStatus);
        }
    }

    public void cancelTask(String requestId) {
        requestRepository.findById(requestId).ifPresent(entity -> {
            if (entity.getStatus() == RequestState.Status.IN_PROGRESS) {
                entity.setStatus(RequestState.Status.CANCELLED);
                requestRepository.save(entity);
                cancelledRequestsCounter.increment();
                log.info("ManagerService: Task {} cancelled by user.", requestId);

                // Broadcast через FanoutExchange — каждый воркер получит свою копию
                CrackHashManagerRequest cancelReq = new CrackHashManagerRequest();
                cancelReq.setRequestId(requestId);
                try {
                    rabbitTemplate.convertAndSend(RabbitConfig.CANCEL_EXCHANGE, "", cancelReq);
                    log.info("ManagerService: Sent CANCEL broadcast for task {} to cancel_broadcast_exchange", requestId);
                } catch (Exception e) {
                    log.error("ManagerService: Failed to broadcast cancel for task {}", requestId, e);
                }
            }
        });
    }

    public void cancelAllTasks() {
        log.info("ManagerService: Global cancellation triggered.");

        // 1. Отменяем все активные задачи в MongoDB
        List<RequestEntity> allActive = requestRepository.findAll();
        int cancelledCount = 0;
        for (RequestEntity entity : allActive) {
            if (entity.getStatus() == RequestState.Status.IN_PROGRESS ||
                entity.getStatus() == RequestState.Status.ERROR) {
                entity.setStatus(RequestState.Status.CANCELLED);
                entity.setUnsent(false); // Снимаем флаг переотправки
                requestRepository.save(entity);
                cancelledRequestsCounter.increment();
                cancelledCount++;
                log.info("ManagerService: Task {} status set to CANCELLED", entity.getId());
            }
        }
        log.info("ManagerService: Cancelled {} tasks in DB", cancelledCount);

        // 2. Очищаем tasks_queue — воркеры после перезапуска не будут подхватывать старые задачи
        try {
            rabbitAdmin.purgeQueue(RabbitConfig.TASKS_QUEUE, false);
            log.info("ManagerService: Purged tasks_queue successfully");
        } catch (Exception e) {
            log.error("ManagerService: Failed to purge tasks_queue", e);
        }

        // 3. Broadcast CANCEL:ALL через FanoutExchange — каждый живой воркер получит свою копию
        CrackHashManagerRequest cancelReq = new CrackHashManagerRequest();
        cancelReq.setRequestId("ALL");
        try {
            rabbitTemplate.convertAndSend(RabbitConfig.CANCEL_EXCHANGE, "", cancelReq);
            log.info("ManagerService: Sent CANCEL:ALL broadcast to cancel_broadcast_exchange");
        } catch (Exception e) {
            log.error("ManagerService: Failed to broadcast CANCEL:ALL", e);
        }
    }

    // Handles unsent tasks and timeouts
    @Scheduled(fixedDelay = 10000)
    public void scheduledTasks() {
        List<RequestEntity> unsent = requestRepository.findByUnsentTrue();
        for (RequestEntity entity : unsent) {
            // Не отправляем отмененные задачи
            if (entity.getStatus() == RequestState.Status.CANCELLED) {
                log.info("Task {} is CANCELLED. Marking as sent.", entity.getId());
                entity.setUnsent(false);
                requestRepository.save(entity);
                continue;
            }
            log.info("Retrying to send unsent task {}", entity.getId());
            sendPartsToQueue(entity);
        }

        List<RequestEntity> inProgress = requestRepository.findByStatus(RequestState.Status.IN_PROGRESS);
        long now = System.currentTimeMillis();
        for (RequestEntity entity : inProgress) {
            if (now - entity.getStartTime() > timeoutMillis) {
                entity.setStatus(RequestState.Status.ERROR);
                requestRepository.save(entity);
                errorRequestsCounter.increment();
                log.error("Task {} timed out.", entity.getId());
            }
        }
    }
}
