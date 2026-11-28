package com.divyansh.docs_rag_service.Data_Ingestion_Pipeline;

import java.util.List;

import org.springframework.ai.document.Document;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class DataChunking {
    
    @Autowired 
    DataRetrieval dataRetrieval;

    public List<Document> getChunkedData(){
        List<Document> docs = dataRetrieval.getDocs();
        TokenTextSplitter splitter = TokenTextSplitter.builder().build();
        List<Document> chunkedData = splitter.apply(docs);
        return chunkedData;
    }

}
