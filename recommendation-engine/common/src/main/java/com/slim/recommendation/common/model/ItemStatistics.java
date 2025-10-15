package com.slim.recommendation.common.model;

import com.slim.recommendation.common.model.UserEvent.Category;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@Data
@Builder
@NoArgsConstructor
public class ItemStatistics {
    private String itemId;
    private Category category;

    private Long viewCount;
    private Long clickCount;
    private Long addToCartCount;
    private Long purchaseCount;
    private Long wishlistCount;
    private Long shareCount;

    private Double averagePrice;
    private Double clickThroughRate;  // clicks per views
    private Double conversionRate;    // purchases per views
    private Double popularityScore;

    private Long windowStartTimestamp;
    private Long windowEndTimestamp;

    public void calculatePopularityScore() {
        this.popularityScore = 
            (viewCount * 1.0) +
            (clickCount * 2.0) +
            (addToCartCount * 3.0) +
            (wishlistCount * 4.0) +
            (purchaseCount * 10.0) +
            (shareCount * 5.0);
    }
    public void calculateClickThroughRate(){
        if (this.viewCount>0){
            this.clickThroughRate=(double) (this.clickCount/this.viewCount);
        }else{
            this.clickThroughRate=0.0;
        }
        
    }
    public void calculateConversionRate(){
        if (this.viewCount>0){
            this.conversionRate = (double) this.purchaseCount/this.viewCount;
        }else{
            this.conversionRate = 0.0;
        }
    }
}
