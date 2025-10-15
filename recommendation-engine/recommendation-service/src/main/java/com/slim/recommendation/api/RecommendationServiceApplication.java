package com.slim.recommendation.api;

import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;

import org.springframework.stereotype.Service;

import com.slim.recommendation.common.model.ItemStatistics;
import com.slim.recommendation.common.model.RecommendationResponse;
import com.slim.recommendation.common.model.RecommendationResponse.RecommendedItem;
import com.slim.recommendation.common.model.UserEvent.Category;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class RecommendationServiceApplication {
    private final StateServiceStore stateServiceStore;

    public RecommendationResponse getRecommendations(String userId, int limit){
        log.info("Generating recommendation for user: {} at limit:{}",userId,limit);
        List<ItemStatistics> trendingItems = stateServiceStore.getTopKItems(limit);

        if (trendingItems.isEmpty()){
            return RecommendationResponse.builder()
            .userId(userId)
            .recommendations(List.of())
            .algorithm("trending")
            .timestamp(Instant.now().toEpochMilli())
            .build();
        }

        List<RecommendedItem> recommendations = trendingItems.stream()
            .map(stats -> RecommendedItem.builder()
            .itemId(stats.getItemId())
            .category(stats.getCategory())
            .score(stats.getPopularityScore())
            .reason("Trending item with high popularity")
            .price(stats.getAveragePrice())
            .views(stats.getViewCount())
            .purchases(stats.getPurchaseCount())
            .build())
        .collect(Collectors.toList());

        return RecommendationResponse.builder()
            .userId(userId)
            .recommendations(recommendations)
            .algorithm("trending")
            .timestamp(Instant.now().toEpochMilli())
            .build();
        
    }
    public RecommendationResponse getRecommendationsByCategory(String userId,Category category, int limit){
        List<ItemStatistics> getStatsByCategory = stateServiceStore.getTopKItemsInCategory(category,limit);

        if (getStatsByCategory.isEmpty()){
            return RecommendationResponse.builder()
            .userId(userId)
            .recommendations(List.of())
            .algorithm("trending")
            .timestamp(Instant.now().toEpochMilli())
            .build();
        }

        List<RecommendedItem> recommendations = getStatsByCategory.stream()
        .map(stats->RecommendedItem.builder().itemId(stats.getItemId())
            .category(stats.getCategory())
            .score(stats.getPopularityScore())
            .reason("Trending item with high popularity")
            .price(stats.getAveragePrice())
            .views(stats.getViewCount())
            .purchases(stats.getPurchaseCount())
            .build())
        .collect(Collectors.toList());

        return RecommendationResponse.builder()
        .userId(userId)
        .recommendations(recommendations)
        .algorithm("trending")
        .timestamp(Instant.now().toEpochMilli())
        .build();
    }
      public List<ItemStatistics> getAllTrendingItems() {
        return stateServiceStore.getAllItemStatistics();
}
}
