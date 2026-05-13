package ru.nsu.fit.crackhash.worker.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.UUID;

@Configuration
public class RabbitConfig {

    public static final String TASKS_QUEUE = "tasks_queue";
    public static final String RESPONSES_QUEUE = "responses_queue";
    public static final String EXCHANGE = "crackhash_exchange";
    public static final String TASKS_ROUTING_KEY = "tasks_routing_key";
    public static final String RESPONSES_ROUTING_KEY = "responses_routing_key";

    // Fanout exchange для широковещательных сигналов отмены
    public static final String CANCEL_EXCHANGE = "cancel_broadcast_exchange";
    // Уникальное имя очереди для данного экземпляра воркера
    public static final String CANCEL_QUEUE_NAME = "cancel_queue_" + UUID.randomUUID();

    @Bean
    public Queue tasksQueue() {
        return new Queue(TASKS_QUEUE, true);
    }

    @Bean
    public Queue responsesQueue() {
        return new Queue(RESPONSES_QUEUE, true);
    }

    // Эксклюзивная, автоудаляемая очередь отмены — уникальная для каждого экземпляра воркера
    @Bean
    public Queue cancelQueue() {
        return new Queue(CANCEL_QUEUE_NAME, false, true, true);
    }

    @Bean
    public DirectExchange exchange() {
        return new DirectExchange(EXCHANGE);
    }

    @Bean
    public FanoutExchange cancelExchange() {
        return new FanoutExchange(CANCEL_EXCHANGE);
    }

    @Bean
    public Binding tasksBinding(Queue tasksQueue, DirectExchange exchange) {
        return BindingBuilder.bind(tasksQueue).to(exchange).with(TASKS_ROUTING_KEY);
    }

    @Bean
    public Binding responsesBinding(Queue responsesQueue, DirectExchange exchange) {
        return BindingBuilder.bind(responsesQueue).to(exchange).with(RESPONSES_ROUTING_KEY);
    }

    @Bean
    public Binding cancelBinding(Queue cancelQueue, FanoutExchange cancelExchange) {
        return BindingBuilder.bind(cancelQueue).to(cancelExchange);
    }

    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }

    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter());
        // Все ответы воркеров персистентны — не теряются при рестарте RabbitMQ (Тест 3)
        template.setBeforePublishPostProcessors(message -> {
            message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            return message;
        });
        return template;
    }
}
