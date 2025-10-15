package com.slim.recommendation.processor;

import java.time.Duration;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.slim.recommendation.common.model.ItemStatistics;
import com.slim.recommendation.common.model.UserEvent;

import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class ItemTrendTopology {
    @Value("${kafka.topic.user-events}")
    private String USER_EVENT_TOPIC;
    @Value("${kafka.topic.item-statistics}")
    private String ITEM_STATS_TOPIC;

    @Autowired
    public void buildPipeline(StreamsBuilder streamsBuilder){
        JsonSerde<UserEvent> userEventSerde = new JsonSerde<>(UserEvent.class);
        JsonSerde<ItemStatistics> itemStatisticsSerde = new JsonSerde<>(ItemStatistics.class);
        KStream<String,UserEvent> userEventsStream = streamsBuilder.stream(USER_EVENT_TOPIC, Consumed.with(Serdes.String(), userEventSerde));
        userEventsStream.foreach((key,event)-> log.debug("Processing event:{}",event));    
        KTable<Windowed<String>, ItemStatistics> windowedItemStatistics = userEventsStream
        .groupBy((key,event)->event.getItemId(),Grouped.with(Serdes.String(), userEventSerde))
        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
        .aggregate(
            ItemStatistics::new,
            (itemId,event,stats)->{
                stats.setItemId(itemId);
                stats.setCategory(event.getCategory());
                if (stats.getViewCount() == null) {
                    stats.setViewCount(0L);
                }
                if (stats.getClickCount() == null){
                    stats.setClickCount(0L);
                }
                if (stats.getAddToCartCount() == null){
                    stats.setAddToCartCount(0L);
                }
                if (stats.getPurchaseCount() == null){
                    stats.setPurchaseCount(0L);
                }
                if (stats.getWishlistCount() == null) {
                    stats.setWishlistCount(0L);
                }
                if (stats.getShareCount() == null){
                    stats.setShareCount(0L);
                }
                if (stats.getAveragePrice() == null) {
                    stats.setAveragePrice(0.0);
                }

                

                switch (event.getEventType()) {
                    case VIEW    -> stats.setViewCount(stats.getViewCount() + 1);
                    case CLICK   -> stats.setClickCount(stats.getClickCount() + 1);
                    case ADD_TO_CART -> stats.setAddToCartCount(stats.getAddToCartCount() + 1);
                    case PURCHASE    -> stats.setPurchaseCount(stats.getPurchaseCount() + 1);
                    case WISHLIST    -> stats.setWishlistCount(stats.getWishlistCount() + 1);
                    case SHARE       -> stats.setShareCount(stats.getShareCount() + 1);
                }

 
                if (event.getPrice()!=null){
                    if (stats.getAveragePrice()==null){
                        stats.setAveragePrice(event.getPrice());
                    }
                    long totalEvents=stats.getViewCount() + stats.getClickCount() + 
                                             stats.getAddToCartCount() + stats.getPurchaseCount() +
                                             stats.getWishlistCount() + stats.getShareCount();
                    stats.setAveragePrice(((stats.getAveragePrice()*totalEvents)+event.getPrice())/(totalEvents+1));
                }
                stats.calculatePopularityScore();
                stats.calculateClickThroughRate();
                stats.calculateConversionRate();
                return stats;
            },
             Materialized.<String,ItemStatistics,WindowStore<Bytes,byte[]>>as("item-statistics-store")
             .withKeySerde(Serdes.String())
             .withValueSerde(itemStatisticsSerde)
        );
        windowedItemStatistics
        .toStream()
        .map((windowedKey,stats)->{
          String itemId = windowedKey.key();  
          stats.setWindowStartTimestamp(windowedKey.window().start());
          stats.setWindowEndTimestamp(windowedKey.window().end());
          return KeyValue.pair(itemId,stats);
        })
        .peek((key,stats)->log.info("Item Statistics: Views:{}, Purchases: {}, Popularity: {}", 
                    stats.getItemId(), 
                    stats.getViewCount(), 
                    stats.getPurchaseCount(),
                    stats.getPopularityScore()))
        .to(ITEM_STATS_TOPIC,Produced.with(Serdes.String(),itemStatisticsSerde));

        log.info("Topology successfully built");
    }       
}
    
