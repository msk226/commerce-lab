package lab.commerce.productmeta.product.read;

import jakarta.persistence.EntityManager;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import lab.commerce.productmeta.product.Product;
import lab.commerce.productmeta.product.ProductResponse;

// DB만 구성에서 트랜잭션 없이 읽는다.
// 읽기 전용 트랜잭션은 조회 1건마다 SELECT 앞뒤로 문장 5개(읽기 전용 설정·autocommit 끄기·COMMIT·되돌리기)를 더 보낸다.
// Spring Data의 findById는 그 자체에 읽기 전용 트랜잭션이 붙어 있어서, 저장소를 거치지 않고 EntityManager로 바로 읽는다.
// ORM(Hibernate)은 그대로 두고 트랜잭션만 뺀다. 트랜잭션 밖이라 공유 EntityManager가 호출마다 새 영속성 컨텍스트를 연다.
public class NoTxDbProductReader implements ProductReader {
    private final EntityManager entityManager;

    public NoTxDbProductReader(EntityManager entityManager) {
        this.entityManager = entityManager;
    }

    @Override
    public Optional<ProductResponse> findById(Long id) {
        return Optional.ofNullable(entityManager.find(Product.class, id)).map(ProductResponse::from);
    }

    @Override
    public Map<Long, Optional<ProductResponse>> findAllById(Set<Long> ids) {
        Map<Long, Optional<ProductResponse>> found = new LinkedHashMap<>();
        ids.forEach(id -> found.put(id, findById(id)));
        return found;
    }
}
