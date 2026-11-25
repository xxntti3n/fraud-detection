package com.example.fraud.agent;

import java.util.List;

/** Kết luận của agent cho một candidate; đủ cột để ghi cả Iceberg lẫn bảng alerts. */
public record Verdict(
    String verdictId,
    String candidateId,
    String promptVersion,
    String decision,
    List<String> reasons,
    double confidence) {}
