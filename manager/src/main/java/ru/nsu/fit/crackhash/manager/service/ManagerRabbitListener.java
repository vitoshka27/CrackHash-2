package ru.nsu.fit.crackhash.manager.service;

import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;
import ru.nsu.fit.crackhash.manager.config.RabbitConfig;
import ru.nsu.fit.crackhash.model.CrackHashWorkerResponse;

@Service
public class ManagerRabbitListener {

    private static final Logger log = LoggerFactory.getLogger(ManagerRabbitListener.class);
    private final ManagerService managerService;

    public ManagerRabbitListener(ManagerService managerService) {
        this.managerService = managerService;
    }

    /**
     * Получает ответы от воркеров из responses_queue.
     * MANUAL ack: если менеджер упадёт в процессе обработки, сообщение вернётся в очередь
     * и будет повторно обработано после рестарта.
     */
    @RabbitListener(queues = RabbitConfig.RESPONSES_QUEUE, ackMode = "MANUAL")
    public void receiveWorkerResponse(CrackHashWorkerResponse response,
                                      Channel channel,
                                      @Header(AmqpHeaders.DELIVERY_TAG) long tag) {
        try {
            log.info("Manager received response for task {} part {}", response.getRequestId(), response.getPartNumber());
            managerService.processWorkerResponse(response);
            channel.basicAck(tag, false);
        } catch (Exception e) {
            log.error("Failed to process worker response for task {} part {}: {}",
                    response.getRequestId(), response.getPartNumber(), e.getMessage());
            try {
                // Requeue — при следующем потреблении обработаем снова
                channel.basicNack(tag, false, true);
            } catch (Exception ex) {
                log.error("Failed to nack response message", ex);
            }
        }
    }
}
