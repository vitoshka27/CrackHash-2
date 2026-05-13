package ru.nsu.fit.crackhash.manager.repository;

import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;
import ru.nsu.fit.crackhash.manager.model.entity.RequestEntity;
import ru.nsu.fit.crackhash.manager.model.RequestState;

import java.util.List;

@Repository
public interface RequestRepository extends MongoRepository<RequestEntity, String> {
    List<RequestEntity> findByStatus(RequestState.Status status);
    long countByStatus(RequestState.Status status);
    List<RequestEntity> findByUnsentTrue();
}
