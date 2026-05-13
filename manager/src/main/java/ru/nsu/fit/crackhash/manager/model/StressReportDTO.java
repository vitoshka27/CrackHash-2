package ru.nsu.fit.crackhash.manager.model;

import lombok.Data;
import java.util.List;

@Data
public class StressReportDTO {
    private String conclusion;
    private int breakingPoint;
    private int totalSuccess;
    private int totalErrors;
    private List<StressPhaseResult> phases;
}
