package org.flexlb.dao.constraint;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import org.flexlb.dao.loadbalance.Request;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes(@JsonSubTypes.Type(value = InputTokensConstraint.class, name = InputTokensConstraint.TYPE))
public interface BucketConstraint {

    @JsonIgnore
    String getType();

    boolean matches(Request request);

    void validate(String path);
}
