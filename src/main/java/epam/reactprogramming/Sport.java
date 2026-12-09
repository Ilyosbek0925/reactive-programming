package epam.reactprogramming;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

@Table("sport")
public record Sport(@Id @Column("id") Integer id, @Column("name") String name) {
}