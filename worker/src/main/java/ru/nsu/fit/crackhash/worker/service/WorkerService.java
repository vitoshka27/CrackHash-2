package ru.nsu.fit.crackhash.worker.service;

import org.paukov.combinatorics3.Generator;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import ru.nsu.fit.crackhash.model.CrackHashManagerRequest;
import ru.nsu.fit.crackhash.model.CrackHashWorkerResponse;
import ru.nsu.fit.crackhash.model.CrackHashWorkerResponse.Answers;
import ru.nsu.fit.crackhash.worker.config.RabbitConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.bind.DatatypeConverter;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class WorkerService {

    private static final Logger log = LoggerFactory.getLogger(WorkerService.class);

    private final RabbitTemplate rabbitTemplate;
    private final RestTemplate restTemplate = new RestTemplate();
    private final Set<String> cancelledRequests = ConcurrentHashMap.newKeySet();
    private volatile boolean globalCancellationActive = false;

    @Value("${manager.url:http://manager:8086}")
    private String managerUrl;

    public WorkerService(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void cancelTask(String requestId) {
        log.info("WorkerService: Received cancellation signal for Task {}", requestId);
        cancelledRequests.add(requestId);
        log.info("WorkerService: Added {} to cancelledRequests set. Size: {}", requestId, cancelledRequests.size());
    }

    public void cancelAllTasks() {
        log.info("WorkerService: Received GLOBAL cancellation signal. Setting globalCancellationActive = true");
        globalCancellationActive = true;
        // Не очищаем cancelledRequests — сохраняем индивидуальные отмены
        log.info("WorkerService: globalCancellationActive = true. All new tasks will be rejected.");
    }

    public boolean isGlobalCancellationActive() {
        return globalCancellationActive;
    }

    public void processTask(CrackHashManagerRequest request) {
        long startTime = System.currentTimeMillis();
        boolean resultSent = false;
        boolean wasCancelled = false;
        try {
            // Проверяем глобальную отмену
            if (globalCancellationActive) {
                log.info("Task {} ignored due to GLOBAL cancellation.", request.getRequestId());
                wasCancelled = true;
            }
            // Проверяем локальную отмену
            else if (cancelledRequests.contains(request.getRequestId())) {
                log.info("Task {} ignored due to specific cancellation.", request.getRequestId());
                wasCancelled = true;
            }
            // Проверяем статус задачи в менеджере через HTTP
            else if (isTaskCancelled(request.getRequestId())) {
                log.info("Task {} is CANCELLED in manager. Ignoring.", request.getRequestId());
                cancelledRequests.add(request.getRequestId());
                wasCancelled = true;
            }
            else {
                log.info("Worker started Part {} of Task {}. Alphabet size: {}, MaxLen: {}",
                    request.getPartNumber(), request.getRequestId(), request.getAlphabet().getSymbols().size(), request.getMaxLength());
                
                List<String> foundWords = performBruteForce(request, startTime);
                
                if (globalCancellationActive || cancelledRequests.contains(request.getRequestId()) || isTaskCancelled(request.getRequestId())) {
                    log.info("Task {} was cancelled during execution. Aborting result dispatch.", request.getRequestId());
                    wasCancelled = true;
                } else {
                    sendResult(request.getRequestId(), request.getPartNumber(), foundWords);
                    resultSent = true;
                    double duration = (System.currentTimeMillis() - startTime) / 1000.0;
                    log.info("Worker finished Part {} of Task {}. Found {} matches in {}s.",
                        request.getPartNumber(), request.getRequestId(), foundWords.size(), duration);
                }
            }
        } catch (Exception e) {
            log.error("Error working on task {}: {}", request.getRequestId(), e.getMessage());
        } finally {
            // Всегда отправляем ответ менеджеру, чтобы он мог обновить статус части
            if (!resultSent) {
                if (wasCancelled) {
                    log.info("Task {} was cancelled. Sending empty response to acknowledge completion.", request.getRequestId());
                }
                sendResult(request.getRequestId(), request.getPartNumber(), new ArrayList<>());
            }
        }
    }

    private boolean isTaskCancelled(String requestId) {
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
            return "CANCELLED".equals(response.getBody());
        } catch (Exception e) {
            // Если не удалось получить статус - не блокируем обработку
            log.debug("Failed to get status for task {}: {}", requestId, e.getMessage());
            return false;
        }
    }

    private List<String> performBruteForce(CrackHashManagerRequest request, long startTime) throws NoSuchAlgorithmException {
        List<String> results = new ArrayList<>();
        MessageDigest md5 = MessageDigest.getInstance("MD5");
        
        int partNumber = request.getPartNumber();
        int partCount = request.getPartCount();
        List<String> alphabet = request.getAlphabet().getSymbols();
        final String reqId = request.getRequestId();
        final String targetHash = request.getHash().toLowerCase();
        
        log.info("performBruteForce: Starting for Task {} Part {}. globalCancellationActive={}, cancelledRequests.contains={}",
            reqId, partNumber, globalCancellationActive, cancelledRequests.contains(reqId));

        for (int length = 1; length <= request.getMaxLength(); length++) {
            // Проверяем отмену чаще - в начале каждой длины
            if (globalCancellationActive || cancelledRequests.contains(reqId)) {
                log.info("performBruteForce: Breaking at length {} due to cancellation.", length);
                break;
            }
            // Проверяем статус в менеджере каждые 2 длины
            if (length % 2 == 0 && isTaskCancelled(reqId)) {
                log.info("performBruteForce: Breaking at length {} due to CANCELLED status in manager.", length);
                cancelledRequests.add(reqId);
                break;
            }
            
            long totalCombinations = (long) Math.pow(alphabet.size(), length);
            long limit = totalCombinations / partCount;
            long skip = (partNumber - 1) * limit;

            if (partNumber == partCount) {
                limit = totalCombinations - skip;
            }

            log.info("Part {}: Length {}. Total: {}, Skipping: {}, Limit: {}", partNumber, length, totalCombinations, skip, limit);

            Iterator<List<String>> it = Generator.permutation(alphabet)
                    .withRepetitions(length)
                    .iterator();

            // Skip others combinations
            for (long i = 0; i < skip; i++) {
                // Проверка отмены каждые 100 итераций для более быстрой реакции
                if (i % 100 == 0) {
                    if (globalCancellationActive || cancelledRequests.contains(reqId)) {
                        log.info("performBruteForce: Breaking during skip at i={} due to cancellation", i);
                        return results;
                    }
                    // Проверяем статус в менеджере каждые 100000 итераций
                    if (i % 100000 == 0 && isTaskCancelled(reqId)) {
                        log.info("performBruteForce: Breaking during skip at i={} due to CANCELLED status", i);
                        cancelledRequests.add(reqId);
                        return results;
                    }
                }
                if (it.hasNext()) it.next();
            }

            // Processing loop
            for (long i = 0; i < limit; i++) {
                // Проверка отмены каждые 100 итераций для более быстрой реакции
                if (i % 100 == 0) {
                    if (globalCancellationActive || cancelledRequests.contains(reqId)) {
                        log.info("performBruteForce: Breaking during processing at i={} due to cancellation", i);
                        return results;
                    }
                    // Проверяем статус в менеджере каждые 100000 итераций
                    if (i % 100000 == 0 && isTaskCancelled(reqId)) {
                        log.info("performBruteForce: Breaking during processing at i={} due to CANCELLED status", i);
                        cancelledRequests.add(reqId);
                        return results;
                    }
                    // Логирование прогресса каждые 10 миллионов итераций
                    if (i % 10_000_000 == 0 && i > 0) {
                        log.info("Part {}: Processing progress - {}/{} ({:.1f}%)", partNumber, i, limit, (i * 100.0 / limit));
                    }
                    // Небольшая задержка каждые 10000 итераций для снижения нагрузки на CPU
                    if (i % 10000 == 0) {
                        try {
                            Thread.sleep(1);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return results;
                        }
                    }
                }
                if (!it.hasNext()) break;
                
                List<String> wordList = it.next();
                String word = String.join("", wordList);
                
                md5.reset();
                md5.update(word.getBytes());
                byte[] digest = md5.digest();
                String hash = DatatypeConverter.printHexBinary(digest).toLowerCase();
                
                if (hash.equals(targetHash)) {
                    double foundAt = (System.currentTimeMillis() - startTime) / 1000.0;
                    results.add(word + " (" + foundAt + "s)");
                }
            }
        }
        return results;
    }

    private void sendResult(String requestId, int partNumber, List<String> words) {
        CrackHashWorkerResponse response = new CrackHashWorkerResponse();
        response.setRequestId(requestId);
        response.setPartNumber(partNumber);
        
        Answers answers = new Answers();
        if (words != null && !words.isEmpty()) {
            answers.getWords().addAll(words);
        }
        response.setAnswers(answers);
        
        try {
            rabbitTemplate.convertAndSend(RabbitConfig.EXCHANGE, RabbitConfig.RESPONSES_ROUTING_KEY, response);
            log.info("Sent result for Part {} of Task {} to RabbitMQ", partNumber, requestId);
        } catch (Exception e) {
            log.error("Error sending result to RabbitMQ for task {}: {}", requestId, e.getMessage());
        }
    }
}
