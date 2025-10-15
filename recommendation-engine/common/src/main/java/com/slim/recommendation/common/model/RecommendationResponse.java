package com.slim.recommendation.common.model;

import java.util.List;

import com.slim.recommendation.common.model.UserEvent.Category;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class RecommendationResponse {
    private String userId;
    private List<RecommendedItem> recommendations;
    private String algorithm;
    private Long timestamp;
    
    @Data
    @Builder
    @AllArgsConstructor
       public static class RecommendedItem {
        private String itemId;
        private Category category;
        private Double score;
        private Double price;
        private Long views;
        private Long purchases;
        private String reason;
    }
}
