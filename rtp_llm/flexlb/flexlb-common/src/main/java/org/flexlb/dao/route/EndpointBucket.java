package org.flexlb.dao.route;

import lombok.Data;
import org.flexlb.dao.constraint.BucketConstraint;

import java.util.List;

@Data
public class EndpointBucket {

    private String name;
    private List<BucketConstraint> constraints = List.of();
    private Endpoint endpoint;
}
