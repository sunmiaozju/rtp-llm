package org.flexlb.dao.constraint;

import lombok.Data;
import org.flexlb.config.ConfigValidationException;

/**
 * 输入 token 数包含上下界；未配置的一侧不设限。
 */
@Data
public class InputTokenRange {

    private Long min;
    private Long max;

    public void validate(String path) {
        if (min == null && max == null) {
            throw new ConfigValidationException(path, "min or max is required");
        }
        if (min != null && min < 0) {
            throw new ConfigValidationException(path + ".min", "must be non-negative");
        }
        if (max != null && max < 0) {
            throw new ConfigValidationException(path + ".max", "must be non-negative");
        }
        if (min != null && max != null && min > max) {
            throw new ConfigValidationException(path, "min must not exceed max");
        }
    }

    public boolean matches(long inputTokens) {
        return (min == null || inputTokens >= min) && (max == null || inputTokens <= max);
    }
}
