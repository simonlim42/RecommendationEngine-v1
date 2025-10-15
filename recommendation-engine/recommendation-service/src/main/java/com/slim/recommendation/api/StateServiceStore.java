package com.slim.recommendation.api;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import com.slim.recommendation.common.model.ItemStatistics;
import com.slim.recommendation.common.model.UserEvent.Category;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class StateServiceStore {
    private final StreamsBuilderFactoryBean streamsBuilderFactoryBean;
    private static final String ITEM_STATISTICS_STORE = "item-statistics-store";
    
    public List<ItemStatistics> getTopKItems(int k){
        try{
            ReadOnlyKeyValueStore<String,ItemStatistics> store = getItemStatisticsStore();
            List<ItemStatistics> allItems = new ArrayList<>();
            try (KeyValueIterator<String, ItemStatistics> iterator = store.all()){
                while (iterator.hasNext()){
                    var entry = iterator.next();
                    allItems.add(entry.value);
                }
                
            }
            return allItems.stream()
            .sorted(Comparator.comparing(ItemStatistics::getPopularityScore).reversed())
            .limit(k)
            .collect(Collectors.toList());
        }catch(Exception e){
            log.error("Error querying trending items", e);
            return new ArrayList<>();
        }
    }

    public List<ItemStatistics> getTopKItemsInCategory(Category category, int k){
        try{
            ReadOnlyKeyValueStore<String,ItemStatistics> store = getItemStatisticsStore();
            List<ItemStatistics> categoryItems = new ArrayList<>();
            try(KeyValueIterator<String,ItemStatistics> iterator = store.all()){
                while(iterator.hasNext()){
                    var entry = iterator.next();
                    ItemStatistics stats=entry.value;
                    if(stats.getCategory() != null && stats.getCategory().equals(category)){
                        categoryItems.add(stats);
                    }
                }
            }
            return categoryItems.stream()
            .sorted(Comparator.comparing(ItemStatistics::getPopularityScore).reversed())
            .limit(k)
            .collect(Collectors.toList());
        }catch(Exception e){
            log.error("Error querying items by category: {}", category, e);
            return new ArrayList<>();
        }

    }
    public ItemStatistics getItemStatistic(String itemId){
        try{
            ReadOnlyKeyValueStore<String,ItemStatistics> statStore=getItemStatisticsStore();
            return statStore.get(itemId);
        }
        catch (Exception e) {
            log.error("Error getting item statistics for: {}", itemId, e);
            return null;
        }
    }
    public List<ItemStatistics> getAllItemStatistics(){
        try{
            ReadOnlyKeyValueStore<String,ItemStatistics> statStore=getItemStatisticsStore();
            KeyValueIterator<String,ItemStatistics>  entries = statStore.all();
            List<ItemStatistics> allItemStats = new ArrayList<>();
            while (entries.hasNext()){
                var entry = entries.next();
                ItemStatistics stats = entry.value;
                allItemStats.add(stats);
            }
            return allItemStats;
        }catch(Exception e){
            log.error("Error getting item statistics for all items.",e);
            return null;
        }
    }
    public ReadOnlyKeyValueStore<String,ItemStatistics> getItemStatisticsStore(){
        KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();

        if( kafkaStreams == null){
            throw new IllegalStateException("KafkaStreams not initialized");
        }
        return kafkaStreams.store(
            StoreQueryParameters.fromNameAndType(ITEM_STATISTICS_STORE,QueryableStoreTypes.keyValueStore())
        );
    }
    
    
}
