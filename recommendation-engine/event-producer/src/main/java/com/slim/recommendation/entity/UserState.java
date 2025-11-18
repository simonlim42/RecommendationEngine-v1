package com.slim.recommendation.entity;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;

@Entity
public class UserState {
    @Id 
    private String userId;
    
}
