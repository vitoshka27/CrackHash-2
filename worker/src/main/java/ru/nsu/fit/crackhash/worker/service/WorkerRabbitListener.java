package ru.nsu.fit.crackhash.worker.service;

import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import ru.nsu.fit.crackhash.model.CrackHashManagerRequest;
import ru.nsu.fit.crackhash.worker.config.RabbitConfig;

@Service
public class WorkerRabbitListener {

    private static final Logger log = LoggerFactory.getLogger(WorkerRabbitListener.class);
    private final WorkerService workerService;
    private final RestTemplate restTemplate = new RestTemplate();

    @Value("${manager.url:http://manager:8086}")
    private String managerUrl;

    public WorkerRabbitListener(WorkerService workerService) {
        this.workerService = workerService;
    }

    /**
     * Основной listener задач из tasks_queue.
     * При старте воркера проверяет статус задачи в менеджере перед обработкой.
     */
    @RabbitListener(queues = RabbitConfig.TASKS_QUEUE, ackMode = "MANUAL")
    public void receiveTask(CrackHashManagerRequest request, Channel channel,
                            @Header(AmqpHeaders.DELIVERY_TAG) long tag) {
        try {
            // CANCEL-сигналы в tasks_queue больше не используем — только для совместимости
            if (request.getRequestId() != null && request.getRequestId().startsWith("CANCEL:")) {
                log.warn("RabbitListener: Received legacy CANCEL signal in tasks_queue — discarding: {}",
                        request.getRequestId());
                channel.basicAck(tag, false);
                return;
            }

            // Если активна глобальная отмена — ACK и игнорируем
            if (workerService.isGlobalCancellationActive()) {
                log.info("RabbitListener: Ignoring task {} part {} due to global cancellation",
                        request.getRequestId(), request.getPartNumber());
                channel.basicAck(tag, false);
                return;
            }

            // Проверяем статус задачи в менеджере через HTTP
            String taskStatus = getTaskStatus(request.getRequestId());
            if ("CANCELLED".equals(taskStatus) || "READY".equals(taskStatus) || "NOT_FOUND".equals(taskStatus)) {
                log.info("RabbitListener: Task {} has status '{}' — skipping.", request.getRequestId(), taskStatus);
                channel.basicAck(tag, false);
                return;
            }

            log.info("RabbitListener: Processing task {} part {} (status: {})",
                    request.getRequestId(), request.getPartNumber(), taskStatus);
            workerService.processTask(request);
            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("Failed to process task {}: {}", request.getRequestId(), e.getMessage());
            try {
                channel.basicNack(tag, false, true); // Requeue
            } catch (Exception ex) {
                log.error("Failed to nack message", ex);
            }
        }
    }

    /**
     * Listener широковещательных сигналов отмены.
     * Каждый воркер получает свою копию сообщения через уникальную fanout-очередь.
     */
    @RabbitListener(queues = "#{@cancelQueue.name}", ackMode = "MANUAL")
    public void receiveCancelBroadcast(CrackHashManagerRequest request, Channel channel,
                                       @Header(AmqpHeaders.DELIVERY_TAG) long tag) {
        try {
            if (request == null || request.getRequestId() == null) {
                channel.basicAck(tag, false);
                return;
            }

            String requestId = request.getRequestId();
            log.info("RabbitListener [CANCEL BROADCAST]: Received signal '{}'", requestId);

            if ("ALL".equals(requestId)) {
                workerService.cancelAllTasks();
                log.info("RabbitListener [CANCEL BROADCAST]: globalCancellationActive = true");
            } else {
                workerService.cancelTask(requestId);
                log.info("RabbitListener [CANCEL BROADCAST]: Task {} added to cancelled set", requestId);
            }

            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("Failed to process cancel broadcast: {}", e.getMessage());
            try {
                channel.basicAck(tag, false);
            } catch (Exception ex) {
                log.error("Failed to ack cancel broadcast", ex);
            }
        }
    }

    private String getTaskStatus(String requestId) {
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.set("Accept", "text/plain");
            HttpEntity<Void> entity = new HttpEntity<>(headers);
            ResponseEntity<String> response = restTemplate.exchange(
                managerUrl + "/internal/api/manager/hash/crack/request/" + requestId + "/status",
                HttpMethod.GET,
                entity,
                String.class
            );
            return response.getBody();
        } catch (Exception e) {
            log.warn("Failed to get status for task {}: {}", requestId, e.getMessage());
            return null;
        }
    }
}
