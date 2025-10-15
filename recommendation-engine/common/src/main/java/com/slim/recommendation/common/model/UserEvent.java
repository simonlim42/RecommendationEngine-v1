package com.slim.recommendation.common.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserEvent {
    private String userId;
    private String itemId;
    private EventType eventType;
    private String sessionId;
    private Category category;
    private Double price;
    private Integer durationInSeconds;

    public enum EventType{  
        VIEW,
        CLICK,
        ADD_TO_CART,
        PURCHASE,
        WISHLIST,
        SHARE
    }
    public enum Category {
    ELECTRONICS,
    BOOKS,
    CLOTHING,
    HOME_AND_GARDEN,
    SPORTS_AND_OUTDOORS,
    TOYS_AND_GAMES,
    FOOD_AND_BEVERAGE,
    BEAUTY
}
    @Override
    public String toString(){
        return String.format("UserEvent{user=%s, item=%s, type=%s,}",userId,itemId,eventType);
    }

}
