package org.flexlb.dao.route;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;
import org.flexlb.dao.constraint.BucketConstraint;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

@JsonIgnoreProperties(ignoreUnknown = true)
@Data
public class GroupRoleEndpoint {

    @JsonProperty("group")
    private String group;

    @JsonProperty("prefill_endpoint")
    private Endpoint prefillEndpoint;

    @JsonProperty("decode_endpoint")
    private Endpoint decodeEndpoint;

    @JsonProperty("decode_buckets")
    private List<EndpointBucket> decodeBuckets;

    @JsonProperty("vit_endpoint")
    private Endpoint vitEndpoint;

    @JsonProperty("encoder_endpoint")
    private Endpoint encoderEndpoint;

    @JsonProperty("pd_fusion_endpoint")
    private Endpoint pdFusionEndpoint;

    void applyGroupToEndpoints() {
        String endpointGroup = group == null ? "" : group;
        for (Endpoint endpoint : getAllEndpoints()) {
            endpoint.setGroup(endpointGroup);
        }
    }

    void validateDecodeBuckets() {
        if (decodeBuckets == null) {
            return;
        }
        if (decodeEndpoint != null) {
            throw new IllegalArgumentException("Configure only one of decode_endpoint and decode_buckets");
        }
        if (decodeBuckets.isEmpty()) {
            throw new IllegalArgumentException("decode_buckets must not be empty");
        }
        Set<String> bucketNames = new HashSet<>();
        for (int index = 0; index < decodeBuckets.size(); index++) {
            EndpointBucket bucket = decodeBuckets.get(index);
            String path = "decode_buckets[" + index + "]";
            if (bucket == null || bucket.getEndpoint() == null) {
                throw new IllegalArgumentException(path + ".endpoint must be configured");
            }
            String name = bucket.getName();
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException(path + ".name must not be blank");
            }
            if (!bucketNames.add(name)) {
                throw new IllegalArgumentException(path + ".name must be unique within the group: " + name);
            }
            List<BucketConstraint> constraints = bucket.getConstraints();
            String constraintsPath = path + ".constraints";
            if (constraints == null) {
                throw new IllegalArgumentException(constraintsPath + " must not be null");
            }
            if (index == decodeBuckets.size() - 1) {
                if (!constraints.isEmpty()) {
                    throw new IllegalArgumentException(constraintsPath + " must be omitted or empty for the last bucket");
                }
                continue;
            }
            if (constraints.isEmpty()) {
                throw new IllegalArgumentException(constraintsPath + " must not be empty before the last bucket");
            }
            for (int constraintIndex = 0; constraintIndex < constraints.size(); constraintIndex++) {
                String constraintPath = constraintsPath + "[" + constraintIndex + "]";
                BucketConstraint constraint = constraints.get(constraintIndex);
                if (constraint == null) {
                    throw new IllegalArgumentException(constraintPath + " must not be null");
                }
                constraint.validate(constraintPath);
            }
        }
    }

    @JsonIgnore
    public List<RoleType> getRoleTypes() {
        List<RoleType> roleTypes = new ArrayList<>();
        if (prefillEndpoint != null) {
            roleTypes.add(RoleType.PREFILL);
        }
        if (decodeEndpoint != null || decodeBuckets != null) {
            roleTypes.add(RoleType.DECODE);
        }
        if (vitEndpoint != null) {
            roleTypes.add(RoleType.VIT);
        }
        if (encoderEndpoint != null) {
            roleTypes.add(RoleType.ENCODER);
        }
        if (pdFusionEndpoint != null) {
            roleTypes.add(RoleType.PDFUSION);
        }
        return roleTypes;
    }

    List<Endpoint> getAllEndpoints() {
        List<Endpoint> endpoints = new ArrayList<>();
        for (RoleType role : getRoleTypes()) {
            endpoints.addAll(getRoleEndpoints(role));
        }
        return endpoints;
    }

    public List<Endpoint> getRoleEndpoints(RoleType roleType) {
        if (roleType == RoleType.DECODE && decodeBuckets != null) {
            return decodeBuckets.stream().map(EndpointBucket::getEndpoint).toList();
        }
        Endpoint endpoint = switch (roleType) {
            case PREFILL -> prefillEndpoint;
            case DECODE -> decodeEndpoint;
            case VIT -> vitEndpoint;
            case ENCODER -> encoderEndpoint;
            case PDFUSION -> pdFusionEndpoint;
            default -> null;
        };
        return endpoint == null ? List.of() : List.of(endpoint);
    }
}
