package com.slim.materializer;

import org.springframework.stereotype.Service;

import com.slim.recommendation.common.model.UserEvent;

@Service
class UserMaterializerService {
    public void applyUserEvent(String key, UserEvent value){
        System.out.println("Key is" + key + "and event is" + value);
    }
}
