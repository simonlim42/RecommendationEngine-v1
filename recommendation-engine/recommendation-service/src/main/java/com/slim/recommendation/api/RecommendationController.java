package com.slim.recommendation.api;

import java.util.List;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.slim.recommendation.common.model.ItemStatistics;
import com.slim.recommendation.common.model.RecommendationResponse;
import com.slim.recommendation.common.model.UserEvent.Category;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;


@Slf4j
@RestController
@RequestMapping("/api/recommendations")
@RequiredArgsConstructor
public class RecommendationController {
    private final RecommendationService recommendationService;

    @GetMapping
    public ResponseEntity<RecommendationResponse> getRecommendations(
        @RequestParam String userId,
        @RequestParam(defaultValue="10") int limit){
            log.info("API requestL Get recommendations for user: {}, limit: {}",userId,limit);
            RecommendationResponse response;
            response = recommendationService.getRecommendations(userId,limit);
            return ResponseEntity.ok(response);
        }
    @GetMapping("category")
    public ResponseEntity<RecommendationResponse> getCategoryRecommendations(
        @RequestParam String userId,
        @RequestParam Category category,
        @RequestParam(defaultValue="10") int limit) {
        log.info("API Request: Get recommendations for userId:{}, category:{} ",userId,category);
        RecommendationResponse response;
        response = recommendationService.getRecommendationsByCategory(userId, category, limit);
        return ResponseEntity.ok(response);
    }
    
    @GetMapping("trending")
    public ResponseEntity<List<ItemStatistics>> getTrendingRecommendations(){
        log.info("API request: Get all trending items.");
        List<ItemStatistics> response;
        response = recommendationService.getAllTrendingItems();
        return ResponseEntity.ok(response);
    }
        
}
